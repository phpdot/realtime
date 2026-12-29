<?php

declare(strict_types=1);

/**
 * Pluggable membership + broadcast + presence + identity store.
 *
 * Two implementations:
 * - TableAdapter: Swoole\Table (dev / single-instance, cross-worker shared memory).
 * - RedisAdapter: Redis pub/sub + HASH/SET (production / multi-instance).
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Contract;

interface Adapter
{
    /**
     * How many seconds past its time a departure may still be on its way to being told: they are looked at once a
     * second. One older was left behind by a worker that died, and is waited for by nobody.
     */
    public const int TOLD_WITHIN = 2;

    /**
     * Add an fd to room(s). A room only records who is in it; what a connection shows is kept
     * once, on the connection ({@see self::show()}).
     *
     * @param list<string> $rooms Room names.
     * @param int $fd
     * @param bool $seen Whether the connection is seen in these rooms (presence), or only listens.
     *
     * @return void
     */
    public function add(int $fd, array $rooms, bool $seen = false): void;

    /**
     * Remove an fd from room(s).
     *
     * @param list<string> $rooms Room names.
     * @param int $fd
     *
     * @return void
     */
    public function del(int $fd, array $rooms): void;

    /**
     * Remove an fd from ALL rooms + identity maps (disconnect cleanup).
     *
     * @param int $fd
     *
     * @return void
     */
    public function delAll(int $fd): void;

    /**
     * Broadcast a JSON frame to all fds in the target rooms, excluding exceptFds.
     *
     * @param string $jsonFrame The encoded event: {"event":"...","data":...}
     * @param list<string> $rooms Target rooms (empty = all connections).
     * @param list<int> $exceptFds Fds to exclude.
     *
     * @return void
     */
    public function broadcast(string $jsonFrame, array $rooms, array $exceptFds): void;

    /**
     * Send a JSON frame to ONE fd (direct/private message).
     *
     * @param int $fd
     * @param string $jsonFrame
     *
     * @return void
     */
    public function send(int $fd, string $jsonFrame): void;

    /**
     * List members in room(s).
     *
     * @param list<string> $rooms Room names.
     *
     * @return list<array{fd: int, presence: array<mixed, mixed>|null}>
     */
    public function members(array $rooms): array;

    /**
     * Count members in room(s).
     *
     * @param list<string> $rooms Room names.
     *
     * @return int
     */
    public function count(array $rooms): int;

    /**
     * Keeps what a connection shows to the rooms it is seen in, replacing what it showed before.
     *
     * @param int $fd
     * @param array<mixed, mixed> $presence
     *
     * @throws \PHPdot\Realtime\Exception\InvalidPresenceException When the connection is not held or it cannot be kept
     *
     * @return void
     */
    public function show(int $fd, array $presence): void;

    /**
     * What a connection shows (null if unknown or it shows nothing).
     *
     * @param int $fd
     *
     * @return array<mixed, mixed>|null
     */
    public function presenceOf(int $fd): null|array;

    /**
     * The rooms a connection is seen in — a subset of {@see self::roomsOf()}.
     *
     * @param int $fd
     *
     * @return list<string>
     */
    public function seenIn(int $fd): array;

    /**
     * Get the rooms an fd belongs to.
     *
     * @param int $fd
     *
     * @return list<string>
     */
    public function roomsOf(int $fd): array;

    /**
     * Tags a connection so it can be found and closed later.
     *
     * @param int $fd
     * @param string $tag A hash from {@see \PHPdot\Realtime\Tag::of()}, never a raw value
     *
     * @throws \PHPdot\Realtime\Exception\InvalidTagException When the connection is not held or the tag cannot be kept
     *
     * @return void
     */
    public function tag(int $fd, string $tag): void;

    /**
     * The connections this process can reach that carry a tag.
     *
     * @param string $tag
     *
     * @return list<int>
     */
    public function tagged(string $tag): array;

    /**
     * Closes every connection that carries a tag, on every node.
     *
     * @param string $tag
     * @param int $code
     * @param string $reason
     *
     * @return void
     */
    public function closeTagged(string $tag, int $code, string $reason): void;

    /**
     * Takes connections out of each of these rooms, on every node, leaving them open: all of
     * them, or only those that carry a tag. When only some leave, the room is told
     * `presence:left` for each that was seen there; when all leave, nobody is left to tell.
     * However many rooms, it travels between nodes as one message.
     *
     * @param list<string> $rooms
     * @param string|null $tag A hash from {@see \PHPdot\Realtime\Tag::of()}, or null for everyone
     *
     * @return void
     */
    public function evict(array $rooms, null|string $tag): void;

    /**
     * Records that a connection seen in a room closed while its person may come back: a departure waiting to be
     * told, found by the person on every node.
     *
     * @param string $room
     * @param string $person A hash of the person's value, never the value itself
     * @param int $fd
     * @param array<mixed, mixed>|null $presence What the connection showed, for whoever comes in meanwhile
     * @param int $seconds How long the departure waits before it is told
     *
     * @return bool Whether it was kept; one that was not is told at once
     */
    public function depart(string $room, string $person, int $fd, null|array $presence, int $seconds): bool;

    /**
     * Whom this room still waits for, on every node: closed a moment ago, and not yet told gone, those included whose
     * time is over but for {@see self::TOLD_WITHIN}.
     *
     * @param string $room
     *
     * @return array<string, array<mixed, mixed>|null> What each showed last, by the person's hash
     */
    public function waitedFor(string $room): array;

    /**
     * Whether somebody is in each of these rooms, on any node, and whom one room still waits for: all of it as it stood in one
     * moment, so whoever closes or comes back meanwhile is found in the one or in the other.
     *
     * @param list<string> $rooms
     * @param string $waiting The room whose departures are asked for
     *
     * @return array{list<bool>, array<string, array<mixed, mixed>|null>} In the order of the rooms, then as {@see self::waitedFor()} answers
     */
    public function look(array $rooms, string $waiting): array;

    /**
     * Takes one waiting departure of this person in this room, from any node: they came back, so neither their
     * leaving nor their return is told.
     *
     * @param string $room
     * @param string $person
     *
     * @return bool Whether one was waiting
     */
    public function returned(string $room, string $person): bool;

    /**
     * Takes this connection's departure when its wait is over.
     *
     * @param string $room
     * @param string $person
     * @param int $fd
     *
     * @return bool Whether it was still waiting (nobody came back): then the room is told it left
     */
    public function departed(string $room, string $person, int $fd): bool;
}
