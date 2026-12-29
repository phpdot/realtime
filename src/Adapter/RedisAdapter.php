<?php

declare(strict_types=1);

/**
 * RedisAdapter — the MULTI-NODE adapter. Membership, presence and identity live in
 * Redis (shared across every server instance), and broadcasts relay between nodes over
 * Redis pub/sub: a node PUBLISHes to the broadcast channel and each node's
 * {@see RedisSubscriber} fans the frame out to ITS OWN local connections (a node can
 * only push to its own fds). Connections are identified globally as "{nodeId}:{fd}".
 *
 * Redis key schema (prefix default "rt"):
 * - {p}:conn:{node}:{fd}  HASH {rooms(json), seen(json), presence(json)} — one per connection
 * - {p}:room:{room}       HASH {"{node}:{fd}" => "1"}           — room membership only
 * - {p}:broadcast         pub/sub channel                       — the broadcast relay
 * - {p}:nodes             SET  {nodeId}                         — cluster node registry
 * - {p}:node:{node}       string, TTL                          — a node's liveness heartbeat
 * - {p}:nodeconns:{node}  SET  {fd}                            — a node's conns, for reaping
 * - {p}:reaping:{node}    string, TTL (NX)                     — single-winner reap lock
 * - {p}:leaving:{room}    HASH {"{person}:{node}:{fd}" => {due, presence}(json)}, TTL — departures waiting to be told
 *
 * Fan-out is uncapped (Redis holds membership, so the single-node ~1000/room blob cap is
 * gone) and O(local): {@see deliver()} pushes from a per-worker in-memory index, never
 * reading Redis on the hot path. Ungraceful node death leaks membership (no delAll runs),
 * so {@see heartbeatNode()} + {@see reap()} publish per-node liveness and reap the
 * membership of nodes whose heartbeat has expired — see those methods. count() uses HLEN
 * (O(1)) for the common single-room case. Still open: a members() roster cap for very
 * large rooms, and cross-node one-to-one routing (direct). Tags are never written to Redis:
 * each worker keeps the tags of its own connections in memory, and closing a tag is relayed.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Adapter;

use Closure;
use PHPdot\Contracts\Server\ConnectionSenderInterface;
use PHPdot\Realtime\Contract\MultiNodeAdapter;
use PHPdot\Realtime\Contract\RedisCommands;
use PHPdot\Realtime\Event;
use PHPdot\Realtime\Exception\InvalidPresenceException;
use PHPdot\Realtime\Exception\InvalidTagException;
use Throwable;

final class RedisAdapter implements MultiNodeAdapter
{
    /**
     * Connections cleaned per reap batch before pausing to pace Redis under a huge dead node.
     */
    private const int REAP_BATCH = 500;

    /**
     * Pub/sub envelope kind: close the connections that carry a tag, cluster-wide (vs. a normal message relay).
     */
    private const string KIND_CLOSE_TAGGED = 'close-tagged';

    /**
     * Pub/sub envelope kind: take connections out of a room, cluster-wide.
     */
    private const string KIND_EVICT = 'evict';

    private const string KIND_TOLD = 'told';

    /**
     * Who in this worker hears what is told to the workers themselves, and who hears that the line broke.
     *
     * @var list<array{Closure(string, string): void, Closure(): void}>
     */
    private array $told = [];

    /**
     * The tags of THIS worker's connections, by tag. Kept in memory only.
     *
     * @var array<string, array<int, true>>
     */
    private array $localTags = [];

    /**
     * The same, by connection — what to forget when it closes.
     *
     * @var array<int, list<string>>
     */
    private array $tagsOfFd = [];

    /**
     * Every local fd owned by THIS worker — the target set for a global broadcast.
     *
     * @var array<int, true>
     */
    private array $localFds = [];

    /**
     * room => set of THIS worker's local fds in it — the fan-out index. Redis holds
     * the global roster; this holds only what this worker can actually push to, so
     * fan-out never reads Redis on the hot path and never double-delivers (each fd is
     * owned by exactly one worker under sticky dispatch).
     *
     * @var array<string, array<int, true>>
     */
    private array $localRooms = [];

    /**
     * What each local socket is in, by fd.
     *
     * @var array<int, HeldRooms>
     */
    private array $held = [];

    /**
     * Back rooms, presence, and cross-node broadcast relay with Redis.
     *
     * @param Closure(): RedisCommands $connect Yields a coroutine-safe command connection.
     * @param ConnectionSenderInterface $sender Pushes frames to a local connection by fd.
     * @param string $nodeId Unique per server INCARNATION — a restarted process must never
     *                       reuse its predecessor's id, or its own expired entries become
     *                       unreapable (reap never touches self). Derive it from something
     *                       the restart changes: the server heartbeat's stable identity
     *                       plus the master pid or boot time. A ':' is tolerated — the key
     *                       parser splits on the LAST one.
     * @param string $prefix Key prefix namespacing this cluster's Redis keys.
     * @param string $personKey The presence key that says who the person is, so one who is in the room on another
     *                          connection is not told gone with a dead node's; '' tells every connection's leaving
     */
    public function __construct(
        private readonly Closure $connect,
        private readonly ConnectionSenderInterface $sender,
        private readonly string $nodeId,
        private readonly string $prefix = 'rt',
        private readonly string $personKey = '',
    ) {}

    public function add(int $fd, array $rooms, bool $seen = false): void
    {
        $held = $this->held[$fd] ??= new HeldRooms();

        if ($held->isClosed) {
            return;
        }

        /**
         * A name that cannot be written is refused before it stands in the list, which could never be written again.
         */
        json_encode($rooms, JSON_THROW_ON_ERROR);
        $this->localFds[$fd] = true;
        $held->rooms = array_values(array_unique([...$held->rooms, ...$rooms]));

        if ($seen) {
            $held->seen = array_values(array_unique([...$held->seen, ...$rooms]));
        }

        $this->written($fd, $held, $rooms);

        /**
         * It hears a room only once the store has it there, and not one it left or was closed out of meanwhile.
         */
        foreach ($held->isClosed ? [] : array_intersect($rooms, $held->rooms) as $room) {
            $this->localRooms[$room][$fd] = true;
        }
    }

    public function del(int $fd, array $rooms): void
    {
        $held = $this->held[$fd] ?? null;

        if ($held === null || $held->isClosed) {
            return;
        }

        $this->letGo($fd, $held, $rooms);
        $this->written($fd, $held, $rooms);
        $held->left = array_values(array_diff($held->left, $rooms));
    }

    /**
     * Out of these rooms from here on, before the store is told: until it was, it may have the socket there still, and the
     * socket's close takes it out.
     *
     * @param list<string> $rooms
     */
    private function letGo(int $fd, HeldRooms $held, array $rooms): void
    {
        $this->forgetRooms($fd, $rooms);
        $held->left = array_values(array_unique([...$held->left, ...array_intersect($held->rooms, $rooms)]));
        $held->rooms = array_values(array_diff($held->rooms, $rooms));
        $held->seen = array_values(array_diff($held->seen, $rooms));
    }

    public function delAll(int $fd): void
    {
        $this->forgetTags($fd);
        $held = $this->held[$fd] ?? null;

        if ($held === null) {
            return;
        }

        $held->isClosed = true;
        $this->forgetRooms($fd, $held->rooms);
        unset($this->localFds[$fd]);
        $this->takenOut($fd, $held);

        /**
         * Only now: when the store failed, whoever asks again finds what is still to be taken out.
         */
        if (($this->held[$fd] ?? null) === $held) {
            unset($this->held[$fd]);
        }
    }

    /**
     * Writes the socket's own list of rooms, and into each of these whether it is in it, in one trip. Two changes of one
     * socket may reach the store in the other order, so what stands is written again when it is another by then; one
     * closed meanwhile is taken out again whole.
     *
     * @param array<string> $changed
     */
    private function written(int $fd, HeldRooms $held, array $changed): void
    {
        $redis = $this->redis();

        do {
            [$rooms, $seen] = [$held->rooms, $held->seen];
            $redis->inOneTrip(function (RedisCommands $redis) use ($fd, $rooms, $seen, $changed): void {
                $redis->hSet($this->connKey($fd), 'rooms', json_encode($rooms, JSON_THROW_ON_ERROR));
                $redis->hSet($this->connKey($fd), 'seen', json_encode($seen, JSON_THROW_ON_ERROR));

                foreach ($changed as $room) {
                    if (in_array($room, $rooms, true)) {
                        $redis->hSet($this->roomKey($room), $this->member($fd), '1');
                    } else {
                        $redis->hDel($this->roomKey($room), $this->member($fd));
                    }
                }

                $redis->sAdd($this->nodeConnsKey($this->nodeId), (string) $fd);
            });
        } while (!$held->isClosed && ($held->rooms !== $rooms || $held->seen !== $seen));

        if ($held->isClosed) {
            $this->takenOut($fd, $held, $changed);
        }
    }

    /**
     * @param array<string> $changed Those a change was on its way to, which its list may name no more
     */
    private function takenOut(int $fd, HeldRooms $held, array $changed = []): void
    {
        $this->redis()->inOneTrip(function (RedisCommands $redis) use ($fd, $held, $changed): void {
            foreach (array_unique([...$held->rooms, ...$held->left, ...$changed]) as $room) {
                $redis->hDel($this->roomKey($room), $this->member($fd));
            }

            $redis->del($this->connKey($fd));
            $redis->sRem($this->nodeConnsKey($this->nodeId), (string) $fd);
        });
    }

    /**
     * @param list<string> $rooms
     */
    private function forgetRooms(int $fd, array $rooms): void
    {
        foreach ($rooms as $room) {
            unset($this->localRooms[$room][$fd]);

            if (($this->localRooms[$room] ?? []) === []) {
                unset($this->localRooms[$room]);
            }
        }
    }

    public function broadcast(string $jsonFrame, array $rooms, array $exceptFds): void
    {
        $this->redis()->publish($this->broadcastChannel(), json_encode([
            'node' => $this->nodeId,
            'rooms' => $rooms,
            'except' => $exceptFds,
            'frame' => $jsonFrame,
        ], JSON_THROW_ON_ERROR));
    }

    public function tag(int $fd, string $tag): void
    {
        if (!isset($this->localFds[$fd])) {
            throw InvalidTagException::unknownConnection($fd);
        }

        if (isset($this->localTags[$tag][$fd])) {
            return;
        }

        $this->localTags[$tag][$fd] = true;
        $this->tagsOfFd[$fd][] = $tag;
    }

    public function tagged(string $tag): array
    {
        return array_keys($this->localTags[$tag] ?? []);
    }

    public function depart(string $room, string $person, int $fd, null|array $presence, int $seconds): bool
    {
        $redis = $this->redis();
        $key = $this->departuresKey($room);
        $field = $this->departureField($person, $fd);
        $due = time() + $seconds;

        /**
         * Written down for the reaper first: a node that dies before telling its departures leaves them behind, and
         * another tells them.
         */
        $untold = json_encode(['due' => $due, 'presence' => $presence, 'room' => $room, 'field' => $field], JSON_THROW_ON_ERROR);
        $waiting = json_encode(['due' => $due, 'presence' => $presence], JSON_THROW_ON_ERROR);
        $redis->inOneTrip(function (RedisCommands $redis) use ($key, $field, $room, $untold, $waiting, $seconds): void {
            $redis->hSet($this->untoldKey(), $this->untoldField($room, $field), $untold);
            $redis->hSet($key, $field, $waiting);
            $redis->expire($key, $seconds + 60);
        });

        return true;
    }

    public function waitedFor(string $room): array
    {
        return self::waited($this->redis()->hGetAll($this->departuresKey($room)));
    }

    public function look(array $rooms, string $waiting): array
    {
        [$counts, $departures] = $this->redis()->hLenEach(array_map($this->roomKey(...), $rooms), $this->departuresKey($waiting));

        return [array_map(static fn(int $count): bool => $count > 0, $counts), self::waited($departures)];
    }

    /**
     * @param array<string, string> $departures As they are kept, by person and connection
     *
     * @return array<string, array<mixed, mixed>|null>
     */
    private static function waited(array $departures): array
    {
        [$since, $waited] = [time() - self::TOLD_WITHIN, []];

        foreach ($departures as $field => $kept) {
            $departure = self::departure($kept);

            if ($departure['due'] >= $since) {
                $waited[explode(':', $field)[0]] = $departure['presence'];
            }
        }

        return $waited;
    }

    public function returned(string $room, string $person): bool
    {
        $redis = $this->redis();
        $key = $this->departuresKey($room);
        $stale = time() - 60;

        foreach ($redis->hGetAll($key) as $field => $kept) {
            if (!str_starts_with($field, $person . ':')) {
                continue;
            }

            /**
             * HDEL answers 1 to one caller only, so two returns on two nodes never take the same departure; one left
             * behind by a node that died before telling it is dropped, never taken for a return.
             */
            if (!$redis->hTake($key, $field)) {
                continue;
            }

            $redis->hDel($this->untoldKey(), $this->untoldField($room, $field));

            if (self::departure($kept)['due'] >= $stale) {
                return true;
            }
        }

        return false;
    }

    public function departed(string $room, string $person, int $fd): bool
    {
        $redis = $this->redis();
        $field = $this->departureField($person, $fd);
        $wasWaiting = $redis->hTake($this->departuresKey($room), $field);
        $redis->hDel($this->untoldKey(), $this->untoldField($room, $field));

        return $wasWaiting;
    }

    public function evict(array $rooms, null|string $tag): void
    {
        $this->redis()->publish($this->broadcastChannel(), json_encode([
            'node' => $this->nodeId,
            'kind' => self::KIND_EVICT,
            'rooms' => $rooms,
            'tag' => $tag,
        ], JSON_THROW_ON_ERROR));
    }

    public function closeTagged(string $tag, int $code, string $reason): void
    {
        $this->redis()->publish($this->broadcastChannel(), json_encode([
            'node' => $this->nodeId,
            'kind' => self::KIND_CLOSE_TAGGED,
            'tag' => $tag,
            'code' => $code,
            'reason' => $reason,
        ], JSON_THROW_ON_ERROR));
    }

    /**
     * Tells every worker of every server something about itself, never its sockets.
     */
    public function tell(string $what, string $name): void
    {
        $this->redis()->publish($this->broadcastChannel(), json_encode([
            'node' => $this->nodeId,
            'kind' => self::KIND_TOLD,
            'what' => $what,
            'name' => $name,
        ], JSON_THROW_ON_ERROR));
    }

    /**
     * @param Closure(string, string): void $heard Given what was told and of what
     * @param Closure(): void $broken The line broke: what was told since is lost
     */
    public function onTold(Closure $heard, Closure $broken): void
    {
        $this->told[] = [$heard, $broken];
    }

    /**
     * Called by {@see RedisSubscriber} when its subscription ended, before it subscribes again.
     */
    public function broken(): void
    {
        foreach ($this->told as [, $broken]) {
            $broken();
        }
    }

    /**
     * The pub/sub channel the broadcast relay publishes to and {@see RedisSubscriber} listens on.
     *
     * @return string
     */
    public function broadcastChannel(): string
    {
        return $this->prefix . ':broadcast';
    }

    /**
     * Fan a relayed broadcast envelope out to THIS node's local connections. Called by
     * {@see RedisSubscriber} for every message on the broadcast channel — INCLUDING
     * frames this node itself published. Delivery is uniform (publish-only, no
     * synchronous same-node fast path, which would double-deliver, since the origin
     * worker owns only some of the node's fds).
     *
     * The envelope's `except` fds are honoured ONLY when the frame originated on this
     * node: fd numbers are per-node, so another node's fd 3 is an unrelated local
     * connection here.
     *
     * @param string $envelope
     *
     * @return void
     */
    public function deliver(string $envelope): void
    {
        $decoded = json_decode($envelope, true);
        if (!is_array($decoded)) {
            return;
        }

        if (($decoded['kind'] ?? null) === self::KIND_CLOSE_TAGGED) {
            $tag = $decoded['tag'] ?? null;
            $code = $decoded['code'] ?? null;
            $reason = $decoded['reason'] ?? null;

            if (is_string($tag) && is_int($code) && is_string($reason)) {
                foreach ($this->tagged($tag) as $fd) {
                    $this->sender->disconnect($fd, $code, $reason);
                }
            }

            return;
        }

        if (($decoded['kind'] ?? null) === self::KIND_EVICT) {
            $tag = $decoded['tag'] ?? null;

            if ($tag === null || is_string($tag)) {
                $this->evictLocal($this->stringListFrom($decoded['rooms'] ?? []), $tag);
            }

            return;
        }

        if (($decoded['kind'] ?? null) === self::KIND_TOLD) {
            $what = $decoded['what'] ?? null;
            $name = $decoded['name'] ?? null;

            if (is_string($what) && is_string($name)) {
                $failed = null;

                /**
                 * One that fails keeps nobody else from hearing it.
                 */
                foreach ($this->told as [$heard]) {
                    try {
                        $heard($what, $name);
                    } catch (Throwable $failure) {
                        $failed ??= $failure;
                    }
                }

                if ($failed !== null) {
                    throw $failed;
                }
            }

            return;
        }

        $frame = $decoded['frame'] ?? null;
        if (!is_string($frame)) {
            return;
        }

        $rooms = $this->stringListFrom($decoded['rooms'] ?? []);
        $fromSelf = ($decoded['node'] ?? null) === $this->nodeId;
        $except = $fromSelf ? $this->intSetFrom($decoded['except'] ?? []) : [];

        $targets = $rooms === [] ? $this->localFds : $this->localFdsInRooms($rooms);

        foreach ($targets as $fd => $_) {
            if (isset($except[$fd])) {
                continue;
            }
            $this->sender->pushWs($fd, $frame);
        }
    }

    public function send(int $fd, string $jsonFrame): void
    {
        $this->sender->pushWs($fd, $jsonFrame);
    }

    public function members(array $rooms): array
    {
        $redis = $this->redis();
        $result = [];
        $seen = [];

        foreach ($rooms as $room) {
            foreach (array_keys($redis->hGetAll($this->roomKey($room))) as $member) {
                if (isset($seen[$member])) {
                    continue;
                }
                $seen[$member] = true;

                $result[] = [
                    'fd' => $this->fdOf($member),
                    'presence' => $this->decodePresence($redis->hGet($this->prefix . ':conn:' . $member, 'presence')),
                ];
            }
        }

        return $result;
    }

    public function count(array $rooms): int
    {
        $redis = $this->redis();
        $seen = [];
        $multi = count($rooms) > 1;

        foreach ($rooms as $room) {
            if (!$multi) {
                return $redis->hLen($this->roomKey($room));
            }
            foreach (array_keys($redis->hGetAll($this->roomKey($room))) as $member) {
                $seen[$member] = true;
            }
        }

        return count($seen);
    }

    public function show(int $fd, array $presence): void
    {
        if (!isset($this->localFds[$fd])) {
            throw InvalidPresenceException::unknownConnection($fd);
        }

        $this->redis()->hSet($this->connKey($fd), 'presence', json_encode($presence, JSON_THROW_ON_ERROR));
        $held = $this->held[$fd] ?? null;

        if ($held === null || $held->isClosed) {
            $this->redis()->del($this->connKey($fd));
        }
    }

    public function presenceOf(int $fd): null|array
    {
        return $this->decodePresence($this->redis()->hGet($this->connKey($fd), 'presence'));
    }

    public function seenIn(int $fd): array
    {
        return isset($this->held[$fd]) ? $this->held[$fd]->seen : [];
    }

    public function roomsOf(int $fd): array
    {
        return isset($this->held[$fd]) ? $this->held[$fd]->rooms : [];
    }

    /**
     * Publish this node's liveness (a TTL key refreshed on a timer) and register it in
     * the cluster node set. Sets the liveness key BEFORE joining the registry, so a peer
     * reaper can never see this node listed without a heartbeat and reap it mid-boot.
     * Call once on start and on every heartbeat tick; $ttlSeconds should be a few times
     * the tick interval so a couple of missed refreshes don't declare the node dead.
     */
    public function heartbeatNode(int $ttlSeconds): void
    {
        $redis = $this->redis();
        $redis->setEx($this->nodeKey($this->nodeId), '1', $ttlSeconds);
        $redis->sAdd($this->nodesKey(), $this->nodeId);
    }

    public function publishStats(array $stats, int $ttlSeconds): void
    {
        $this->redis()->setEx($this->statsKey($this->nodeId), json_encode($stats, JSON_THROW_ON_ERROR), $ttlSeconds);
    }

    public function clusterStats(): array
    {
        $redis = $this->redis();
        $nodes = [];
        $totals = ['nodes' => 0, 'reporting' => 0, 'connections' => 0, 'messagesIn' => 0, 'pushesOk' => 0, 'pushesFailed' => 0];

        foreach ($redis->sMembers($this->nodesKey()) as $nodeId) {
            $totals['nodes']++;
            $stats = $this->decodeStats($redis->get($this->statsKey($nodeId)));
            if ($stats !== null) {
                $totals['reporting']++;
                $totals['connections'] += $this->statInt($stats, 'connections');
                $totals['messagesIn'] += $this->statInt($stats, 'messagesIn');
                $totals['pushesOk'] += $this->statInt($stats, 'pushesOk');
                $totals['pushesFailed'] += $this->statInt($stats, 'pushesFailed');
            }
            $nodes[] = ['nodeId' => $nodeId, 'reporting' => $stats !== null, 'stats' => $stats];
        }

        return ['totals' => $totals, 'nodes' => $nodes];
    }

    /**
     * Decode a node's stats blob, keeping only scalar fields. Null if absent (not reporting)
     * or malformed.
     *
     * @param ?string $json
     *
     * @return array<string, int|float|string>|null
     */
    private function decodeStats(null|string $json): null|array
    {
        if ($json === null) {
            return null;
        }

        $decoded = json_decode($json, true);
        if (!is_array($decoded)) {
            return null;
        }

        $stats = [];
        foreach ($decoded as $key => $value) {
            if (is_string($key) && (is_int($value) || is_float($value) || is_string($value))) {
                $stats[$key] = $value;
            }
        }

        return $stats;
    }

    /**
     * Read one integer stat from a stats map, defaulting to 0.
     *
     * @param array<string, int|float|string> $stats
     * @param string $key
     *
     * @return int
     */
    private function statInt(array $stats, string $key): int
    {
        $value = $stats[$key] ?? 0;

        return is_int($value) ? $value : 0;
    }

    /**
     * Reap every DEAD node's leaked membership. A node is dead when it is in the registry
     * but its liveness key has expired (ungraceful exit — a crash leaves no delAll behind).
     * Runs on a timer on EVERY node, coordinated by a per-dead-node NX lock so each is
     * reaped once cluster-wide; never reaps self. Because nodeId is per-incarnation, a
     * crash-and-restart is a NEW node and the crashed id's entries reap normally.
     *
     * A false reap (a live node whose liveness lapsed on a Redis/network blip) is bounded:
     * ROOM-BROADCAST delivery survives (deliver() fans out from the per-worker in-memory
     * index, which this never touches), but what reads Redis (members(), count()) goes blind to that
     * node's connections until they rejoin. A generous TTL and the under-lock re-check keep it rare.
     *
     * @param Closure(): void|null $yield Called between batches to pace Redis under a huge dead node.
     *
     * @return int Connections reaped.
     */
    public function reap(int $lockTtlSeconds = 30, null|Closure $yield = null): int
    {
        $redis = $this->redis();
        $reaped = 0;
        $this->tellUntold($redis);

        foreach ($redis->sMembers($this->nodesKey()) as $nodeId) {
            if ($nodeId === $this->nodeId || !$this->nodeIsDead($redis, $nodeId)) {
                continue;
            }

            if (!$redis->setNx($this->reapLockKey($nodeId), $this->nodeId, $lockTtlSeconds)) {
                continue;
            }
            if (!$this->nodeIsDead($redis, $nodeId)) {
                continue;
            }

            $reaped += $this->reapNode($redis, $nodeId, $yield);
        }

        return $reaped;
    }

    /**
     * A node is dead when its liveness heartbeat key has expired. Impure: it reads
     * mutable Redis state, so two calls a moment apart can legitimately differ (a node
     * revives) — which is exactly why reap() checks it again under the lock.
     *
     * @phpstan-impure
     *
     * @param RedisCommands $redis
     * @param string $nodeId
     *
     * @return bool
     */
    private function nodeIsDead(RedisCommands $redis, string $nodeId): bool
    {
        return !$redis->exists($this->nodeKey($nodeId));
    }

    /**
     * Remove a dead node's rooms, presence, and connection records; return how many were reaped.
     *
     * @param RedisCommands $redis Coroutine-safe command connection
     * @param string $nodeId The dead node's id
     * @param (Closure(): void)|null $yield Called between batches to pace Redis under a large dead node
     *
     * @return int
     */
    private function reapNode(RedisCommands $redis, string $nodeId, null|Closure $yield): int
    {
        $connsKey = $this->nodeConnsKey($nodeId);
        $count = 0;

        foreach (array_chunk($redis->sMembers($connsKey), self::REAP_BATCH) as $fds) {
            $connKeys = [];
            $gone = [];

            foreach ($fds as $fd) {
                $member = $nodeId . ':' . $fd;
                $connKeys[] = $connKey = $this->prefix . ':conn:' . $member;
                $conn = $redis->hGetAll($connKey);

                foreach ($this->decodeStringList($conn['rooms'] ?? '') as $room) {
                    $redis->hDel($this->roomKey($room), $member);
                }

                foreach ($this->decodeStringList($conn['seen'] ?? '') as $room) {
                    $gone[$room][] = ['fd' => (int) $fd, 'presence' => $this->decodePresence($conn['presence'] ?? null)];
                }

                $count++;
            }

            /**
             * Told before the connections are forgotten: a reap that is cut short here is done again whole.
             */
            $this->tellGone($gone);

            foreach ($connKeys as $connKey) {
                $redis->del($connKey);
            }

            if (count($fds) === self::REAP_BATCH && $yield !== null) {
                $yield();
            }
        }

        $redis->del($connsKey);
        $redis->sRem($this->nodesKey(), $nodeId);

        return $count;
    }

    /**
     * Tells the departures nobody told in their time, whose worker or node died with them. Whoever came into the room
     * while they waited was told those people are here.
     *
     * @param RedisCommands $redis Coroutine-safe command connection
     */
    private function tellUntold(RedisCommands $redis): void
    {
        $since = time() - self::TOLD_WITHIN;
        $gone = [];

        foreach ($redis->hGetAll($this->untoldKey()) as $untold => $kept) {
            $departure = self::departure($kept);
            $kept = json_decode($kept, true);
            $room = is_array($kept) ? ($kept['room'] ?? null) : null;
            $field = is_array($kept) ? ($kept['field'] ?? null) : null;

            if ($departure['due'] >= $since || !$redis->hTake($this->untoldKey(), $untold) || !is_string($room) || !is_string($field)) {
                continue;
            }

            $redis->hDel($this->departuresKey($room), $field);
            $gone[$room][] = ['fd' => $this->fdOf($field), 'presence' => $departure['presence']];
        }

        $this->tellGone($gone);
    }

    /**
     * Tells each room who left it: a person once, and not one who is there on another connection, since everyone of a
     * dead node comes back on another long before it counts as dead.
     *
     * @param array<int|string, list<array{fd: int, presence: array<mixed, mixed>|null}>> $gone By room, whose name PHP keeps as a number when it is one
     */
    private function tellGone(array $gone): void
    {
        foreach ($gone as $room => $connections) {
            $room = (string) $room;
            $known = [];

            foreach ($this->personKey === '' ? [] : $this->members([$room]) as $member) {
                $known[$this->personOf($member['presence']) ?? ''] = true;
            }

            foreach ($connections as ['fd' => $fd, 'presence' => $presence]) {
                $person = $this->personOf($presence);

                if ($person !== null && isset($known[$person])) {
                    continue;
                }

                $known[$person ?? ''] = true;
                $this->broadcast(Event::presence('left', $presence, $fd, $room), [$room], []);
            }
        }
    }

    /**
     * Who a presence says it is, null when it names nobody.
     *
     * @param array<mixed, mixed>|null $presence
     */
    private function personOf(null|array $presence): string|null
    {
        $value = $presence[$this->personKey] ?? null;

        return $this->personKey !== '' && (is_string($value) || is_int($value)) ? 'person:' . $value : null;
    }

    /**
     * Borrow a coroutine-safe Redis command connection.
     *
     * @return RedisCommands
     */
    private function redis(): RedisCommands
    {
        return ($this->connect)();
    }

    /**
     * Union of this worker's local fds across the given rooms.
     *
     * @param list<string> $rooms
     *
     * @return array<int, true>
     */
    private function localFdsInRooms(array $rooms): array
    {
        if (count($rooms) === 1) {
            return $this->localRooms[$rooms[0]] ?? [];
        }

        $targets = [];
        foreach ($rooms as $room) {
            foreach ($this->localRooms[$room] ?? [] as $fd => $_) {
                $targets[$fd] = true;
            }
        }

        return $targets;
    }

    /**
     * Coerce a raw Redis reply into a list of strings.
     *
     * @param mixed $value
     *
     * @return list<string>
     */
    private function stringListFrom(mixed $value): array
    {
        if (!is_array($value)) {
            return [];
        }

        $result = [];
        foreach ($value as $item) {
            if (is_string($item)) {
                $result[] = $item;
            }
        }

        return $result;
    }

    /**
     * Coerce a raw Redis reply into a set (unique keys) of ints.
     *
     * @param mixed $value
     *
     * @return array<int, true>
     */
    private function intSetFrom(mixed $value): array
    {
        if (!is_array($value)) {
            return [];
        }

        $result = [];
        foreach ($value as $item) {
            if (is_int($item)) {
                $result[$item] = true;
            }
        }

        return $result;
    }

    /**
     * Global connection id: "{nodeId}:{fd}".
     *
     * @param int $fd
     *
     * @return string
     */
    private function member(int $fd): string
    {
        return $this->nodeId . ':' . $fd;
    }

    /**
     * Fd of.
     *
     * @param string $member
     *
     * @return int
     */
    private function fdOf(string $member): int
    {
        $pos = strrpos($member, ':');

        return $pos === false ? 0 : (int) substr($member, $pos + 1);
    }

    /**
     * Conn key.
     *
     * @param int $fd
     *
     * @return string
     */
    private function connKey(int $fd): string
    {
        return $this->prefix . ':conn:' . $this->nodeId . ':' . $fd;
    }

    /**
     * The departures one room waits to be told, by person and connection.
     */
    private function departuresKey(string $room): string
    {
        return $this->prefix . ':leaving:' . $room;
    }

    /**
     * Every departure of every room that was not told yet, for the reaper to find without knowing the rooms.
     */
    private function untoldKey(): string
    {
        return $this->prefix . ':untold';
    }

    private function untoldField(string $room, string $field): string
    {
        return sha1($room) . ':' . $field;
    }

    private function departureField(string $person, int $fd): string
    {
        return $person . ':' . $this->nodeId . ':' . $fd;
    }

    /**
     * @return array{due: int, presence: array<mixed, mixed>|null}
     */
    private static function departure(string $kept): array
    {
        $kept = json_decode($kept, true);
        $due = is_array($kept) ? ($kept['due'] ?? 0) : 0;
        $presence = is_array($kept) ? ($kept['presence'] ?? null) : null;

        return ['due' => is_int($due) ? $due : 0, 'presence' => is_array($presence) ? $presence : null];
    }

    /**
     * Room key.
     *
     * @param string $room
     *
     * @return string
     */
    private function roomKey(string $room): string
    {
        return $this->prefix . ':room:' . $room;
    }

    /**
     * Puts this worker's sockets out of these rooms, all of them or those of a tag; whoever was seen in one by a tag's
     * eviction is told gone there. Every one is out of every room before the store is asked anything, so none of them
     * hears a room on because the store failed for another; what failed is thrown once all were tried.
     *
     * @param list<string> $rooms
     */
    private function evictLocal(array $rooms, null|string $tag): void
    {
        $out = [];

        foreach ($this->held as $fd => $held) {
            $of = array_values(array_intersect($held->rooms, $rooms));

            if ($held->isClosed || $of === [] || ($tag !== null && !isset($this->localTags[$tag][$fd]))) {
                continue;
            }

            $out[$fd] = [$held, $of, $tag === null ? [] : array_intersect($held->seen, $of)];
            $this->letGo($fd, $held, $of);
        }

        $failed = null;
        $tried = static function (Closure $work) use (&$failed): void {
            try {
                $work();
            } catch (Throwable $failure) {
                $failed ??= $failure;
            }
        };

        foreach ($out as $fd => [$held, $of, $seen]) {
            $presence = null;
            $isRead = false;

            if ($seen !== []) {
                $tried(function () use ($fd, &$presence, &$isRead): void {
                    $presence = $this->presenceOf($fd);
                    $isRead = true;
                });
            }

            $tried(fn() => $this->written($fd, $held, $of));

            foreach ($isRead ? $seen : [] as $room) {
                $tried(fn() => $this->broadcast(Event::presence('left', $presence, $fd, $room), [$room], []));
            }
        }

        if ($failed instanceof Throwable) {
            throw $failed;
        }
    }

    /**
     * What a connection shows, from its stored JSON.
     *
     * @param string|null $json
     *
     * @return array<mixed, mixed>|null
     */
    private function decodePresence(null|string $json): null|array
    {
        if ($json === null || $json === '') {
            return null;
        }

        $decoded = json_decode($json, true);

        return is_array($decoded) ? $decoded : null;
    }

    /**
     * Drops what this worker remembers of a connection's tags.
     *
     * @param int $fd
     *
     * @return void
     */
    private function forgetTags(int $fd): void
    {
        foreach ($this->tagsOfFd[$fd] ?? [] as $tag) {
            unset($this->localTags[$tag][$fd]);

            if (($this->localTags[$tag] ?? []) === []) {
                unset($this->localTags[$tag]);
            }
        }

        unset($this->tagsOfFd[$fd]);
    }

    /**
     * SET of every registered nodeId in the cluster.
     *
     * @return string
     */
    private function nodesKey(): string
    {
        return $this->prefix . ':nodes';
    }

    /**
     * A node's liveness key (TTL heartbeat).
     *
     * @param string $nodeId
     *
     * @return string
     */
    private function nodeKey(string $nodeId): string
    {
        return $this->prefix . ':node:' . $nodeId;
    }

    /**
     * SET of the fds a node owns — the reaper's enumeration index.
     *
     * @param string $nodeId
     *
     * @return string
     */
    private function nodeConnsKey(string $nodeId): string
    {
        return $this->prefix . ':nodeconns:' . $nodeId;
    }

    /**
     * Single-winner lock so a dead node is reaped once cluster-wide.
     *
     * @param string $nodeId
     *
     * @return string
     */
    private function reapLockKey(string $nodeId): string
    {
        return $this->prefix . ':reaping:' . $nodeId;
    }

    /**
     * A node's self-expiring stats snapshot key.
     *
     * @param string $nodeId
     *
     * @return string
     */
    private function statsKey(string $nodeId): string
    {
        return $this->prefix . ':stats:' . $nodeId;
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
}
