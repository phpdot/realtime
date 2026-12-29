<?php

declare(strict_types=1);

/**
 * TableAdapter — the SINGLE-NODE adapter, backed by Swoole\Table (shared memory,
 * cross-worker within one instance). Reaches clients through the sender seam, so
 * it never names a concrete server.
 *
 * MUST be constructed BEFORE the server forks its workers (Swoole\Table is only
 * shared memory if created pre-fork) — i.e. resolve it once at bootstrap.
 *
 * KNOWN SINGLE-NODE LIMITS (Swoole\Table stores each membership set as a JSON blob
 * in a fixed-width string column; oversized writes are truncated, not errored):
 * Tune the widths below for larger rooms, or move to the multi-node RedisAdapter.
 * - Membership mutations are get-modify-set on one row (not atomic across the
 * read+write), so two coroutines joining the SAME room concurrently can drop one
 * write. Fine for human-paced rooms; a hot fan-in room needs the RedisAdapter.
 * - Presence dedups by fd, so one user across N tabs appears N times.
 *
 * For multi-node (rooms/presence across instances), RedisAdapter implements
 * this same interface — hand it to the Hub instead of this adapter and rooms
 * and presence live in Redis, shared across every instance.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Adapter;

use PHPdot\Contracts\Server\ConnectionSenderInterface;
use PHPdot\Realtime\Contract\Adapter;
use PHPdot\Realtime\Event;
use PHPdot\Realtime\Exception\InvalidPresenceException;
use PHPdot\Realtime\Exception\InvalidTagException;
use Swoole\Table;

final class TableAdapter implements Adapter
{
    /**
     * @var Table<array<string, string>>
     */
    private Table $connections;

    /**
     * @var Table<array<string, string>>
     */
    private Table $rooms;

    /**
     * Departures waiting to be told, one row per closed connection, shared by every worker so a return on another
     * worker finds them.
     *
     * @var Table<array<string, int|string>>
     */
    private Table $departures;

    /**
     * Back rooms and presence for a single node in shared Swoole tables.
     *
     * @param int $maxConnections Table capacity for connections.
     * @param int $maxRooms Table capacity for rooms.
     * @param int $presenceBytes Width of what one connection shows, as JSON.
     * @param ConnectionSenderInterface $sender Pushes frames to a local connection by fd.
     * @param int $maxDepartures Table capacity for departures waiting to be told.
     */
    public function __construct(
        private readonly ConnectionSenderInterface $sender,
        int $maxConnections = 10000,
        int $maxRooms = 5000,
        private readonly int $presenceBytes = 1024,
        private readonly int $tagsBytes = 1024,
        private readonly int $maxDepartures = 4096,
    ) {
        $this->connections = new Table($maxConnections);
        $this->connections->column('tags', Table::TYPE_STRING, $tagsBytes);
        $this->connections->column('presence', Table::TYPE_STRING, $presenceBytes);
        $this->connections->column('rooms', Table::TYPE_STRING, 4096);
        $this->connections->create();

        $this->rooms = new Table($maxRooms);
        $this->rooms->column('fds', Table::TYPE_STRING, 8192);
        $this->rooms->create();

        $this->departures = new Table($maxDepartures);
        $this->departures->column('room', Table::TYPE_STRING, 40);
        $this->departures->column('person', Table::TYPE_STRING, 64);
        $this->departures->column('presence', Table::TYPE_STRING, $presenceBytes);
        $this->departures->column('until', Table::TYPE_INT);
        $this->departures->create();
    }

    public function add(int $fd, array $rooms, bool $seen = false): void
    {
        $row = $this->fetch($this->connections, $fd);
        $current = $row !== null ? $this->decodeRooms($this->str($row, 'rooms')) : [];

        foreach ($rooms as $room) {
            $current[$room] = $seen || ($current[$room] ?? false);
        }

        $this->connections->set((string) $fd, [
            'tags' => $row !== null ? $this->str($row, 'tags') : '[]',
            'presence' => $row !== null ? $this->str($row, 'presence') : '',
            'rooms' => json_encode($current, JSON_THROW_ON_ERROR | JSON_FORCE_OBJECT),
        ]);

        foreach ($rooms as $room) {
            $this->addToRoom($fd, $room);
        }
    }

    public function del(int $fd, array $rooms): void
    {
        foreach ($rooms as $room) {
            $this->removeFromRoom($fd, $room);
        }

        $row = $this->fetch($this->connections, $fd);

        if ($row === null) {
            return;
        }

        $current = $this->decodeRooms($this->str($row, 'rooms'));

        foreach ($rooms as $room) {
            unset($current[$room]);
        }

        $this->connections->set((string) $fd, [
            'tags' => $this->str($row, 'tags'),
            'presence' => $this->str($row, 'presence'),
            'rooms' => json_encode($current, JSON_THROW_ON_ERROR | JSON_FORCE_OBJECT),
        ]);
    }

    public function delAll(int $fd): void
    {
        $row = $this->fetch($this->connections, $fd);
        if ($row === null) {
            return;
        }

        $rooms = array_map(strval(...), array_keys($this->decodeRooms($this->str($row, 'rooms'))));

        foreach ($rooms as $room) {
            $this->removeFromRoom($fd, $room);
        }


        $this->connections->del((string) $fd);
    }

    public function broadcast(string $jsonFrame, array $rooms, array $exceptFds): void
    {
        $exceptSet = array_flip($exceptFds);

        if ($rooms === []) {
            foreach ($this->connections as $fd => $_) {
                $fd = is_numeric($fd) ? (int) $fd : 0;
                if ($fd === 0 || isset($exceptSet[$fd])) {
                    continue;
                }
                $this->sender->pushWs($fd, $jsonFrame);
            }

            return;
        }

        $seen = [];
        foreach ($rooms as $room) {
            $row = $this->fetch($this->rooms, $room);
            if ($row === null) {
                continue;
            }
            $fds = $this->decodeIntList($this->str($row, 'fds'));
            foreach ($fds as $fd) {
                if (isset($exceptSet[$fd]) || isset($seen[$fd])) {
                    continue;
                }
                $seen[$fd] = true;
                $this->sender->pushWs($fd, $jsonFrame);
            }
        }
    }

    public function send(int $fd, string $jsonFrame): void
    {
        $this->sender->pushWs($fd, $jsonFrame);
    }

    public function members(array $rooms): array
    {
        $result = [];
        $seen = [];

        foreach ($rooms as $room) {
            $row = $this->fetch($this->rooms, $room);

            if ($row === null) {
                continue;
            }

            foreach ($this->decodeIntList($this->str($row, 'fds')) as $fd) {
                if (isset($seen[$fd])) {
                    continue;
                }
                $seen[$fd] = true;

                $result[] = ['fd' => $fd, 'presence' => $this->presenceOf($fd)];
            }
        }

        return $result;
    }

    public function count(array $rooms): int
    {
        $seen = [];

        foreach ($rooms as $room) {
            $row = $this->fetch($this->rooms, $room);
            if ($row === null) {
                continue;
            }
            $fds = $this->decodeIntList($this->str($row, 'fds'));
            foreach ($fds as $fd) {
                $seen[$fd] = true;
            }
        }

        return count($seen);
    }

    public function show(int $fd, array $presence): void
    {
        $row = $this->fetch($this->connections, $fd);

        if ($row === null) {
            throw InvalidPresenceException::unknownConnection($fd);
        }

        $encoded = json_encode($presence, JSON_THROW_ON_ERROR);

        if (strlen($encoded) > $this->presenceBytes) {
            throw InvalidPresenceException::tooLarge($fd, strlen($encoded), $this->presenceBytes);
        }

        $kept = $this->connections->set((string) $fd, [
            'tags' => $this->str($row, 'tags'),
            'presence' => $encoded,
            'rooms' => $this->str($row, 'rooms'),
        ]);

        if (!$kept) {
            throw InvalidPresenceException::notKept($fd);
        }
    }

    public function presenceOf(int $fd): null|array
    {
        $row = $this->fetch($this->connections, $fd);

        return $row === null ? null : self::decodePresence($this->str($row, 'presence'));
    }

    public function seenIn(int $fd): array
    {
        $row = $this->fetch($this->connections, $fd);

        if ($row === null) {
            return [];
        }

        return array_map(strval(...), array_keys(array_filter($this->decodeRooms($this->str($row, 'rooms')))));
    }

    public function roomsOf(int $fd): array
    {
        $row = $this->fetch($this->connections, $fd);

        if ($row === null) {
            return [];
        }

        return array_map(strval(...), array_keys($this->decodeRooms($this->str($row, 'rooms'))));
    }

    public function tag(int $fd, string $tag): void
    {
        $row = $this->fetch($this->connections, $fd);

        if ($row === null) {
            throw InvalidTagException::unknownConnection($fd);
        }

        $tags = $this->decodeStringList($this->str($row, 'tags'));

        if (in_array($tag, $tags, true)) {
            return;
        }

        $tags[] = $tag;
        $encoded = json_encode($tags, JSON_THROW_ON_ERROR);

        if (strlen($encoded) > $this->tagsBytes) {
            throw InvalidTagException::noRoom($fd);
        }

        $kept = $this->connections->set((string) $fd, [
            'tags' => $encoded,
            'presence' => $this->str($row, 'presence'),
            'rooms' => $this->str($row, 'rooms'),
        ]);

        if (!$kept) {
            throw InvalidTagException::notKept($fd);
        }
    }

    public function tagged(string $tag): array
    {
        $fds = [];

        foreach ($this->connections as $fd => $row) {
            if (is_numeric($fd) && in_array($tag, $this->decodeStringList($this->str($row, 'tags')), true)) {
                $fds[] = (int) $fd;
            }
        }

        return $fds;
    }

    public function evict(array $rooms, null|string $tag): void
    {
        foreach ($rooms as $room) {
            $this->evictOne($room, $tag);
        }
    }

    public function depart(string $room, string $person, int $fd, null|array $presence, int $seconds): bool
    {
        $key = self::departureKey($room, $person, $fd);
        $row = [
            'room' => sha1($room),
            'person' => $person,
            'presence' => $presence === null ? '' : json_encode($presence, JSON_THROW_ON_ERROR),
            'until' => time() + $seconds,
        ];

        if ($this->departures->count() >= $this->maxDepartures) {
            /**
             * Full: the rows a dead worker left behind are swept; still full, the departure is refused, not lost.
             */
            $stale = time() - 60;

            foreach ($this->departures as $old => $kept) {
                $until = $kept['until'] ?? 0;

                if (is_int($until) && $until < $stale) {
                    $this->departures->del($old);
                }
            }

            if ($this->departures->count() >= $this->maxDepartures) {
                return false;
            }
        }

        return $this->departures->set($key, $row);
    }

    public function waitedFor(string $room): array
    {
        [$room, $since, $waited] = [sha1($room), time() - self::TOLD_WITHIN, []];

        foreach ($this->departures as $row) {
            $until = $row['until'] ?? 0;

            if (($row['room'] ?? null) === $room && is_int($until) && $until >= $since) {
                $waited[$this->str($row, 'person')] = self::decodePresence($this->str($row, 'presence'));
            }
        }

        return $waited;
    }

    public function look(array $rooms, string $waiting): array
    {
        /**
         * Each is asked by itself here, so whom the room waits for is asked on both sides of it.
         */
        $before = $this->waitedFor($waiting);
        $occupied = array_map(fn(string $room): bool => $this->count([$room]) > 0, $rooms);

        return [$occupied, $before + $this->waitedFor($waiting)];
    }

    public function returned(string $room, string $person): bool
    {
        [$room, $now] = [sha1($room), time()];

        foreach ($this->departures as $key => $row) {
            if (($row['room'] ?? null) !== $room || ($row['person'] ?? null) !== $person) {
                continue;
            }

            /**
             * del() answers true for one caller only, so two returns never take the same departure.
             */
            $taken = $this->departures->del($key);
            $until = $row['until'] ?? 0;

            /**
             * One left behind by a worker that died before telling it is dropped, never taken for a return.
             */
            if ($taken && is_int($until) && $until + 60 >= $now) {
                return true;
            }
        }

        return false;
    }

    public function departed(string $room, string $person, int $fd): bool
    {
        return $this->departures->del(self::departureKey($room, $person, $fd));
    }

    public function closeTagged(string $tag, int $code, string $reason): void
    {
        foreach ($this->tagged($tag) as $fd) {
            $this->sender->disconnect($fd, $code, $reason);
        }
    }

    private function evictOne(string $room, null|string $tag): void
    {
        $row = $this->fetch($this->rooms, $room);

        if ($row === null) {
            return;
        }

        $fds = $this->decodeIntList($this->str($row, 'fds'));

        if ($tag !== null) {
            $fds = array_values(array_intersect($fds, $this->tagged($tag)));
        }

        $left = [];

        foreach ($fds as $fd) {
            if ($tag !== null && in_array($room, $this->seenIn($fd), true)) {
                $left[$fd] = $this->presenceOf($fd);
            }

            $this->del($fd, [$room]);
        }

        foreach ($left as $fd => $presence) {
            $this->broadcast(Event::presence('left', $presence, $fd, $room), [$room], []);
        }
    }

    /**
     * Read a row from a Swoole table by key, or null if absent.
     *
     * @param Table<array<string, string>> $table
     * @param int|string $key
     *
     * @return array<string, string>|null
     */
    private function fetch(Table $table, int|string $key): null|array
    {
        $result = $table->get((string) $key);

        if (!is_array($result)) {
            return null;
        }

        /**
         * @var array<string, string> $result
         */
        return $result;
    }

    /**
     * Safely extract a string column from a Table row.
     *
     * @param array<mixed, mixed> $row
     * @param string $key
     *
     * @return string
     */
    private function str(array $row, string $key): string
    {
        $val = $row[$key] ?? '';

        return is_string($val) ? $val : '';
    }

    /**
     * Records a connection in a room.
     *
     * @param int $fd
     * @param string $room
     *
     * @return void
     */
    private function addToRoom(int $fd, string $room): void
    {
        $row = $this->fetch($this->rooms, $room);
        $fds = $row !== null ? $this->decodeIntList($this->str($row, 'fds')) : [];

        if (in_array($fd, $fds, true)) {
            return;
        }

        $fds[] = $fd;

        $this->rooms->set($room, ['fds' => json_encode($fds, JSON_THROW_ON_ERROR)]);
    }

    /**
     * Removes a connection from a room; an empty room is dropped.
     *
     * @param int $fd
     * @param string $room
     *
     * @return void
     */
    private function removeFromRoom(int $fd, string $room): void
    {
        $row = $this->fetch($this->rooms, $room);

        if ($row === null) {
            return;
        }

        $fds = array_values(array_diff($this->decodeIntList($this->str($row, 'fds')), [$fd]));

        if ($fds === []) {
            $this->rooms->del($room);

            return;
        }

        $this->rooms->set($room, ['fds' => json_encode($fds, JSON_THROW_ON_ERROR)]);
    }

    /**
     * A connection's rooms, each with whether it is seen there.
     *
     * @param string $json
     *
     * @return array<bool>
     */
    private function decodeRooms(string $json): array
    {
        $decoded = $json === '' ? [] : json_decode($json, true);

        if (!is_array($decoded)) {
            return [];
        }

        $rooms = [];

        foreach ($decoded as $room => $seen) {
            $rooms[$room] = $seen === true;
        }

        return $rooms;
    }

    /**
     * Decode a JSON array into a list of ints; empty on malformed input.
     *
     * @param string $json
     *
     * @return list<int>
     */
    private function decodeIntList(string $json): array
    {
        if ($json === '') {
            return [];
        }

        $decoded = json_decode($json, true);
        if (!is_array($decoded)) {
            return [];
        }

        $result = [];
        foreach ($decoded as $value) {
            if (is_int($value) || (is_string($value) && is_numeric($value))) {
                $result[] = (int) $value;
            }
        }

        return $result;
    }

    /**
     * Decode a JSON array into a list of strings; empty on malformed input.
     *
     * @param string $json
     *
     * @return list<string>
     */
    private function decodeStringList(string $json): array
    {
        if ($json === '') {
            return [];
        }

        $decoded = json_decode($json, true);
        if (!is_array($decoded)) {
            return [];
        }

        $result = [];
        foreach ($decoded as $value) {
            if (is_string($value)) {
                $result[] = $value;
            } elseif (is_int($value)) {
                $result[] = (string) $value;
            }
        }

        return $result;
    }

    /**
     * @return array<mixed, mixed>|null
     */
    private static function decodePresence(string $json): null|array
    {
        $decoded = $json === '' ? null : json_decode($json, true);

        return is_array($decoded) ? $decoded : null;
    }

    /**
     * One closed connection's departure.
     */
    private static function departureKey(string $room, string $person, int $fd): string
    {
        return sha1($room . "\0" . $person . "\0" . $fd);
    }
}
