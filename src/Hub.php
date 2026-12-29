<?php

declare(strict_types=1);

/**
 * Hub — the server-wide WebSocket hub (the io). Manages connections, rooms,
 * presence, and broadcast routing. Transport-agnostic: it reaches clients only
 * through a ConnectionSenderInterface, never a concrete server.
 *
 * The Hub is driven by the transport's WebSocket handler via
 * handleOpen/handleMessage/handleClose. On open → creates a Socket, fires
 * onConnection handlers. On message → reads the frame in the line's encoding (Wire) and fires the
 * socket's on() handlers (channel routing is a Router concern, layered above).
 * On close → cleanup + presence:left, told at once or, for a person the application names, after a wait in which
 * their return to the room cancels it (a reload is not a departure).
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime;

use Closure;
use PHPdot\Contracts\Realtime\SocketIdentity;
use PHPdot\Contracts\Realtime\SocketStandingInterface;
use PHPdot\Contracts\Server\ConnectionSenderInterface;
use PHPdot\Realtime\Contract\Adapter;
use PHPdot\Realtime\Contract\ReceiveTimes;
use PHPdot\Realtime\Exception\RealtimeException;
use Psr\Http\Message\ServerRequestInterface;
use SensitiveParameter;
use Throwable;

final class Hub
{
    /**
     * @var array<int, Socket> fd→Socket map (this instance's connections).
     */
    private array $sockets = [];

    /**
     * @var list<Closure(Socket): void> Connection handlers.
     */
    private array $onConnectionHandlers = [];

    /**
     * fd → last time (microtime) the transport handler gave a message of the client to touch().
     * The answer to a ping is not among them: heartbeat() asks the sender for that before it
     * reaps. Per-worker, same locality as $sockets.
     *
     * @var array<int, float>
     */
    private array $lastSeen = [];

    /**
     * Departures this worker recorded and will tell when their wait is over.
     *
     * @var list<array{room: string, person: string, fd: int, presence: array<mixed, mixed>|null, due: float, taken?: true}>
     */
    private array $departures = [];

    /**
     * Sockets that closed while the store failed, each with the rooms that were told it is gone: what the store still
     * holds of them is taken out as soon as it answers.
     *
     * @var array<int, array<string, true>>
     */
    private array $unclosed = [];

    /**
     * Sockets being taken out of the store in this moment.
     *
     * @var array<int, true>
     */
    private array $leaving = [];

    /**
     * Track sockets and rooms and fan events out through the adapter.
     *
     * @param Adapter $adapter Room/presence backend (Table or Redis).
     * @param ConnectionSenderInterface $sender Pushes frames to a local connection by fd.
     * @param Wire $wire The line's encoding, to read what a page sends
     * @param int $leaveSeconds How long a closed socket's `presence:left` waits for its person to come back; 0 tells at once
     * @param string $personKey The presence key whose value says who the person is
     */
    public function __construct(
        private readonly Adapter $adapter,
        private readonly ConnectionSenderInterface $sender,
        private readonly Wire $wire = new Wire(),
        private readonly int $leaveSeconds = 0,
        private readonly string $personKey = 'member',
    ) {}

    /**
     * Read a frame a page sent, in the line's encoding.
     *
     * @param string $raw
     *
     * @return array{event: string, channel: string|null, data: mixed, ack: int|null}|null Null if it is not a frame.
     */
    public function receive(string $raw): null|array
    {
        return $this->wire->receive($raw);
    }

    /**
     * The adapter (for Socket/BroadcastOperator to access).
     *
     * @return Adapter
     */
    public function adapter(): Adapter
    {
        return $this->adapter;
    }

    /**
     * Called on WS open — creates a Socket, fires onConnection. One that fails here is held no longer: no close is
     * heard of a socket that never opened.
     *
     * @param int $fd
     * @param ServerRequestInterface $request
     *
     * @return void
     */
    public function handleOpen(int $fd, ServerRequestInterface $request): void
    {
        /**
         * Another had this number, and the store holds it still: it goes first, or this one is taken for it.
         */
        if (isset($this->leaving[$fd])) {
            throw new RealtimeException('The socket that had this number before is still being closed.');
        }

        if (isset($this->unclosed[$fd])) {
            $this->leaveAll($fd);
        }

        $socket = new Socket($fd, $request, $this);
        $this->sockets[$fd] = $socket;
        $this->lastSeen[$fd] = microtime(true);

        try {
            $this->adapter->add($fd, []);

            foreach ($this->onConnectionHandlers as $handler) {
                $handler($socket);
            }
        } catch (Throwable $failure) {
            unset($this->lastSeen[$fd], $this->sockets[$fd]);
            $this->leaveOrLater($fd);

            throw $failure;
        }
    }

    /**
     * Called on WS message — fires the socket's on() handlers. Channel dispatch is a Router concern.
     *
     * @param string $data
     * @param int $fd
     *
     * @return void
     */
    public function handleMessage(int $fd, string $data): void
    {
        $socket = $this->sockets[$fd] ?? null;

        if ($socket === null) {
            return;
        }

        $this->touch($fd);

        $decoded = $this->wire->receive($data);

        if ($decoded === null) {
            return;
        }

        $socket->dispatch($decoded['event'], $decoded['data']);
    }

    /**
     * Called on WS close — fires disconnect handlers, cleans up adapter, presence:left. The socket is let go of whatever
     * fails; what the store could not be told then, it is told later.
     *
     * @param int $fd
     *
     * @return void
     */
    public function handleClose(int $fd): void
    {
        try {
            ($this->sockets[$fd] ?? null)?->fireDisconnect();
        } finally {
            try {
                $this->leaveAll($fd);
            } finally {
                unset($this->lastSeen[$fd], $this->sockets[$fd]);
            }
        }
    }

    /**
     * Takes out of the store what failed to be when its socket closed. A timer calls it; it stops at the first that
     * fails again, for the store is then still away.
     *
     * @return int How many were taken out
     */
    public function closeLeftOver(): int
    {
        $done = 0;

        foreach (array_keys($this->unclosed) as $fd) {
            if (!$this->leaveOrLater($fd)) {
                break;
            }

            $done++;
        }

        return $done;
    }

    private function leaveOrLater(int $fd): bool
    {
        try {
            $this->leaveAll($fd);

            return true;
        } catch (Throwable) {
            return false;
        }
    }

    /**
     * Out of every room, and each it was seen in told so, or told once the wait for its person is over. What fails is
     * kept to be done later, and a room that was told is not told again then.
     */
    private function leaveAll(int $fd): void
    {
        $told = $this->unclosed[$fd] ?? [];
        unset($this->unclosed[$fd]);
        $this->leaving[$fd] = true;

        try {
            $rooms = array_filter($this->adapter->seenIn($fd), static fn(string $room): bool => !isset($told[$room]));
            $presence = $rooms === [] ? null : $this->adapter->presenceOf($fd);

            foreach ($rooms as $room) {
                $this->tellLeft($fd, $presence, $room);
                $told[$room] = true;
            }

            $this->adapter->delAll($fd);
        } catch (Throwable $failure) {
            $this->unclosed[$fd] = $told;

            throw $failure;
        } finally {
            unset($this->leaving[$fd]);
        }
    }

    /**
     * @param array<mixed, mixed>|null $presence
     */
    private function tellLeft(int $fd, null|array $presence, string $room): void
    {
        $person = $this->person($presence);

        /**
         * A departure the store cannot keep (a full table) is told at once rather than lost.
         */
        if ($person === null || !$this->adapter->depart($room, $person, $fd, $presence, $this->leaveSeconds)) {
            $this->adapter->broadcast(Event::presence('left', $presence, $fd, $room), [$room], [$fd]);

            return;
        }

        $this->departures[] = ['room' => $room, 'person' => $person, 'fd' => $fd, 'presence' => $presence, 'due' => microtime(true) + $this->leaveSeconds];
    }

    /**
     * Tells the rooms of this worker's departures whose wait is over that their socket left, unless the person came
     * back meanwhile. A timer calls it; the worker's exit calls it with no wait, so no departure is lost with it.
     *
     * @param float|null $now Current time (microtime); null is now, INF settles every departure. Injectable for tests.
     *
     * @return int How many were told
     */
    public function settleDepartures(null|float $now = null): int
    {
        $now ??= microtime(true);
        $due = [];
        $waiting = [];

        /**
         * The due ones are taken out before any call that may yield: a socket closing meanwhile adds its departure to
         * the list as it is then, and a round that overlaps the next never tells one twice.
         */
        foreach ($this->departures as $departure) {
            if ($departure['due'] > $now) {
                $waiting[] = $departure;
            } else {
                $due[] = $departure;
            }
        }

        $this->departures = $waiting;
        $told = 0;

        while ($due !== []) {
            try {
                $told += $this->settled($due[0]) ? 1 : 0;
            } catch (Throwable $failure) {
                /**
                 * The next round goes on from here: this one and those after it are told then.
                 */
                array_push($this->departures, ...$due);

                throw $failure;
            }

            array_shift($due);
        }

        return $told;
    }

    /**
     * @param array{room: string, person: string, fd: int, presence: array<mixed, mixed>|null, due: float, taken?: true} $departure
     *
     * @return bool Whether the room was told
     */
    private function settled(array &$departure): bool
    {
        if (!isset($departure['taken']) && !$this->adapter->departed($departure['room'], $departure['person'], $departure['fd'])) {
            return false;
        }

        /**
         * Nobody else tells it from here on, so it is not asked for again after a failure.
         */
        $departure['taken'] = true;

        /**
         * The person is still in the room on another socket (a second tab): they have not left it.
         */
        if ($this->stillHere($departure['room'], $departure['person'])) {
            return false;
        }

        $this->adapter->broadcast(
            Event::presence('left', $departure['presence'], $departure['fd'], $departure['room']),
            [$departure['room']],
            [$departure['fd']],
        );

        return true;
    }

    /**
     * Refresh an fd's last-seen time: its client is alive. The transport handler calls this on every
     * message it receives. A PONG does not come to it: the server keeps those to itself.
     *
     * @param float|null $at Timestamp to record (microtime); defaults to now. Injectable for tests.
     * @param int $fd
     *
     * @return void
     */
    public function touch(int $fd, null|float $at = null): void
    {
        if (isset($this->sockets[$fd])) {
            $this->lastSeen[$fd] = $at ?? microtime(true);
        }
    }

    /**
     * Heartbeat sweep — run on a timer, per worker. PINGs every recently-heard connection
     * and disconnects any idle longer than $idleTimeout seconds — a vanished client that
     * stopped answering. The disconnect flows through the transport's close event →
     * handleClose() cleanup. This is the only reliable way to reap a dead PUSH connection
     * (TCP keepalive never fires when the server is actively pushing; verified via a
     * network-partition test).
     *
     * A page that only listens is heard by its PONGs, which only the sender knows of
     * ({@see ReceiveTimes}): ProcessSender does, in a worker. With a sender that does not,
     * a page has to send something more often than $idleTimeout.
     *
     * @param float $idleTimeout Seconds without a sign of the client before a connection is reaped.
     * @param float|null $now Current time (microtime); injectable for tests.
     *
     * @return int Number of connections reaped.
     */
    public function heartbeat(float $idleTimeout, null|float $now = null): int
    {
        $now ??= microtime(true);
        $stale = [];

        foreach (array_keys($this->sockets) as $fd) {
            if ($now - ($this->lastSeen[$fd] ?? $now) > $idleTimeout && $now - $this->lastReceived($fd) > $idleTimeout) {
                $stale[] = $fd;
            } else {
                $this->sender->pingWs($fd);
            }
        }

        foreach ($stale as $fd) {
            $this->sender->disconnect($fd, 1001, 'heartbeat timeout');
        }

        return count($stale);
    }

    private function lastReceived(int $fd): float
    {
        return $this->sender instanceof ReceiveTimes ? $this->sender->lastReceived($fd) ?? 0.0 : 0.0;
    }

    /**
     * Register a handler fired when a new WS connection opens.
     *
     * @param Closure $handler
     *
     * @return void
     */
    public function onConnection(Closure $handler): void
    {
        $this->onConnectionHandlers[] = $handler;
    }

    /**
     * Create a BroadcastOperator targeting room(s). to() is LITERAL (full room).
     *
     * @param string $rooms
     *
     * @return BroadcastOperator
     */
    public function to(string ...$rooms): BroadcastOperator
    {
        return (new BroadcastOperator($this->adapter))->to(...$rooms);
    }

    /**
     * Create a BroadcastOperator excluding specific fd(s).
     *
     * @param int $fds
     *
     * @return BroadcastOperator
     */
    public function except(int ...$fds): BroadcastOperator
    {
        return (new BroadcastOperator($this->adapter))->except(...$fds);
    }

    /**
     * Create a BroadcastOperator targeting ONE specific fd (direct/private message).
     *
     * @param int $fd
     *
     * @return BroadcastOperator
     */
    public function direct(int $fd): BroadcastOperator
    {
        return (new BroadcastOperator($this->adapter))->setTargetFd($fd);
    }

    /**
     * Targets every connected socket, on every node. Everyone is never the default: a
     * broadcast that names no room is refused.
     *
     * @return BroadcastOperator
     */
    public function everyone(): BroadcastOperator
    {
        return (new BroadcastOperator($this->adapter))->everyone();
    }

    /**
     * Get a RoomFacade for presence queries.
     *
     * @param string $name
     *
     * @return RoomFacade
     */
    public function room(string $name): RoomFacade
    {
        return new RoomFacade($this->adapter, $name);
    }

    /**
     * Fetch a Socket by fd (or null if not connected to this instance).
     *
     * @param int $fd
     *
     * @return ?Socket
     */
    public function socket(int $fd): null|Socket
    {
        return $this->sockets[$fd] ?? null;
    }

    /**
     * Every socket this worker owns — for periodic sweeps (e.g. re-validating auth). Per-worker
     * under sticky dispatch, so a sweep on each worker covers all of a node's connections.
     *
     * @return list<Socket>
     */
    public function localSockets(): array
    {
        return array_values($this->sockets);
    }

    /**
     * Takes sockets out of a room at once, on every node, without closing them: everyone when
     * the room's subject is gone, or only the sockets carrying a tag when one person lost
     * access. The rest of the room is told `presence:left` for each that was seen there.
     *
     * A list of rooms is left in one message, however many they are: a thing taken back takes
     * the rooms of all it holds with it. An empty list takes nobody out.
     *
     * @param string|list<string> $rooms
     * @param string|null $tagKind
     * @param string|null $tagValue
     *
     * @throws Exception\InvalidTagException When only half of a tag is given
     *
     * @return void
     */
    public function evict(string|array $rooms, null|string $tagKind = null, #[SensitiveParameter] null|string $tagValue = null): void
    {
        $everyone = $tagKind === null && $tagValue === null;
        $tag = $everyone ? null : Tag::of($tagKind ?? '', $tagValue ?? '');
        $rooms = array_values(array_unique((array) $rooms));

        if ($rooms !== []) {
            $this->adapter->evict($rooms, $tag);
        }
    }

    /**
     * Asks which of this worker's socket identities are no longer allowed — all of them in one
     * question — and closes the sockets of those that are not. Sockets nobody identified are
     * neither asked about nor closed.
     *
     * @param SocketStandingInterface $standing
     * @param int $code
     * @param string $reason
     *
     * @return int How many sockets were closed
     */
    public function closeRevoked(SocketStandingInterface $standing, int $code = 4401, string $reason = 'standing ended'): int
    {
        $identities = [];
        $fdsOf = [];

        foreach ($this->sockets as $fd => $socket) {
            $identity = $socket->identity();

            if ($identity === null || $identity->id === '') {
                continue;
            }

            $key = self::standingKey($identity);

            if ($key === null) {
                continue;
            }

            $fdsOf[$key][] = $fd;
            $identities[$key] ??= $identity;
        }

        $keyOf = [];

        foreach ($identities as $key => $identity) {
            $keyOf[spl_object_id($identity)] = $key;
        }

        if ($identities === []) {
            return 0;
        }

        $closed = 0;

        $revoked = [];

        foreach ($standing->revoked(array_values($identities)) as $identity) {
            $key = $keyOf[spl_object_id($identity)] ?? self::standingKey($identity);

            if ($key !== null) {
                $revoked[$key] = true;
            }
        }

        foreach (array_keys($revoked) as $key) {
            foreach ($fdsOf[$key] ?? [] as $fd) {
                if ($this->sender->disconnect($fd, $code, $reason)) {
                    $closed++;
                }
            }
        }

        return $closed;
    }

    /**
     * Closes every socket tagged with this kind and value, on every node: a session that
     * signed out, the guests of a room that closed.
     *
     * @param string $kind
     * @param string $value
     * @param int $code
     * @param string $reason
     *
     * @return void
     */
    public function closeTagged(string $kind, #[SensitiveParameter] string $value, int $code = 1000, string $reason = 'closed'): void
    {
        $this->adapter->closeTagged(Tag::of($kind, $value), $code, $reason);
    }

    /**
     * Join rooms where the socket is seen: it is told who is here, and the room is told it joined. Whoever closed a
     * moment ago and is still waited for is here: nobody will be told of their return.
     *
     * @param int $fd
     * @param list<string> $rooms
     * @param bool $told Whether it is told who is here
     *
     * @return void
     */
    public function joinRooms(int $fd, array $rooms, bool $told = true): void
    {
        $socket = $this->sockets[$fd] ?? null;

        if ($socket === null) {
            return;
        }

        $presence = $this->adapter->presenceOf($fd);

        foreach ($rooms as $room) {
            /**
             * It closed while the store was asked: entered now, it would stay there.
             */
            if ($this->socket($fd) !== $socket) {
                return;
            }

            $person = $this->person($presence);

            /**
             * In the room before it is told who is here, so that nobody leaves it between the two unheard.
             */
            $this->adapter->add($fd, [$room], true);

            if ($told) {
                $this->adapter->send($fd, Event::encode('presence:here', ['members' => $this->here($room, $fd, $person), 'room' => $room]));
            }

            /**
             * The person's socket that closed a moment ago is still waiting to be told gone: this is them coming back
             * (a reload), so the room is told neither.
             */
            if ($person !== null && $this->adapter->returned($room, $person)) {
                continue;
            }

            $this->adapter->broadcast(
                Event::presence('joined', $presence, $fd, $room),
                [$room],
                [$fd],
            );
        }
    }

    /**
     * Which of these people are here: one of their own sockets is open, or the room they are seen in still waits for them. All
     * of them are looked at in one moment and in one trip, however many they are.
     *
     * @param array<int|string, string> $people The room every socket of a person is in, by the value they are named with in their presence
     * @param string $room The room they are seen in, whose departures wait
     *
     * @return Here Who is, and the moment before it was looked: what is told of a coming or a going since is later
     */
    public function whoIsHere(array $people, string $room): Here
    {
        $at = Event::now();

        if ($people === []) {
            return new Here($at, []);
        }

        [$occupied, $waited] = $this->adapter->look(array_values($people), $room);
        $here = [];

        foreach (array_map(strval(...), array_keys($people)) as $place => $person) {
            if (($occupied[$place] ?? false) || array_key_exists($this->person([$this->personKey => $person]) ?? '', $waited)) {
                $here[] = $person;
            }
        }

        return new Here($at, $here);
    }

    /**
     * Listen to rooms without being seen in them.
     *
     * @param int $fd
     * @param list<string> $rooms
     *
     * @return void
     */
    public function subscribeRooms(int $fd, array $rooms): void
    {
        /**
         * Its close came first: nobody is left to hear them.
         */
        if (!isset($this->sockets[$fd])) {
            return;
        }

        $this->adapter->add($fd, $rooms);
    }

    /**
     * Unsubscribe an fd from silent room(s) — the counterpart to subscribeRooms, no presence.
     *
     * @param list<string> $rooms
     * @param int $fd
     *
     * @return void
     */
    public function unsubscribeRooms(int $fd, array $rooms): void
    {
        $this->adapter->del($fd, $rooms);
    }

    /**
     * Leave rooms the socket was seen in; each is told it left. It is out of all of them before any is told, so none
     * keeps it because another could not be told.
     *
     * @param int $fd
     * @param list<string> $rooms
     *
     * @return void
     */
    public function leaveRooms(int $fd, array $rooms): void
    {
        try {
            $presence = $this->adapter->presenceOf($fd);
        } finally {
            $this->adapter->del($fd, $rooms);
        }

        foreach ($rooms as $room) {
            $this->adapter->broadcast(
                Event::presence('left', $presence, $fd, $room),
                [$room],
                [$fd],
            );
        }
    }

    /**
     * Keeps what a socket shows and tells every room it is seen in.
     *
     * @param int $fd
     * @param array<mixed, mixed> $presence
     *
     * @return void
     */
    public function show(int $fd, array $presence): void
    {
        $this->adapter->show($fd, $presence);

        foreach ($this->adapter->seenIn($fd) as $room) {
            $this->adapter->broadcast(
                Event::presence('updated', $presence, $fd, $room),
                [$room],
                [$fd],
            );
        }
    }

    /**
     * Disconnect an fd (force-close) through the sender seam.
     *
     * @param int $code
     * @param string $reason
     * @param int $fd
     *
     * @return void
     */
    public function disconnectFd(int $fd, int $code, string $reason): void
    {
        $this->sender->disconnect($fd, $code, $reason);
    }

    /**
     * What everyone in the room shows, for one who has just joined it: those seen there, and those it still waits for,
     * each of them once and never the one who asks.
     *
     * The numbers of two nodes' sockets may be equal, so the asker's own entry is told by its number and by what is
     * kept of it, and one alone is left out.
     *
     * Whom it waits for is asked before and after: one who comes back is seen there before they are waited for no more,
     * one who closes is waited for before they are seen no more, and between the two questions either may happen. One
     * waited for only before has come back or was told gone, and who is seen there now says which: the asker heard of
     * that leaving already, and would never hear of it again.
     *
     * @return list<array<mixed, mixed>|null>
     */
    private function here(string $room, int $fd, string|null $asking): array
    {
        $before = $this->leaveSeconds === 0 ? [] : $this->adapter->waitedFor($room);
        $here = [];
        $own = ['fd' => $fd, 'presence' => $this->adapter->presenceOf($fd)];

        foreach ($this->adapter->members([$room]) as $member) {
            if ($member === $own) {
                $own = null;

                continue;
            }

            $here[] = $member['presence'];
        }

        $waited = $this->leaveSeconds === 0 ? [] : $this->adapter->waitedFor($room);
        $settled = array_diff_key($before, $waited);

        foreach ([$asking, ...array_map($this->person(...), $here)] as $person) {
            unset($waited[$person ?? ''], $settled[$person ?? '']);
        }

        foreach ($settled === [] ? [] : $this->adapter->members([$room]) as $member) {
            $person = $this->person($member['presence']) ?? '';

            if (array_key_exists($person, $settled)) {
                unset($settled[$person]);
                $here[] = $member['presence'];
            }
        }

        return [...$here, ...array_values($waited)];
    }

    /**
     * Whether another socket of this person is seen in the room.
     */
    private function stillHere(string $room, string $person): bool
    {
        foreach ($this->adapter->members([$room]) as $member) {
            if ($this->person($member['presence']) === $person) {
                return true;
            }
        }

        return false;
    }

    /**
     * Who a socket's presence says it is, as a hash, when departures wait and the application named the person; null
     * tells its leaving at once. The value is hashed: what a page shows never names a store key.
     *
     * @param array<mixed, mixed>|null $presence
     */
    private function person(null|array $presence): string|null
    {
        if ($this->leaveSeconds === 0 || $presence === null) {
            return null;
        }

        $value = $presence[$this->personKey] ?? null;

        return is_string($value) || is_int($value) ? hash('sha256', $this->personKey . "\0" . $value) : null;
    }

    /**
     * One identity as the standing check tells them apart: its id with every attribute, in name order, so two
     * devices of one user (two sessions) are two identities. Null for attributes that cannot be written down: that
     * socket alone is left out of the check, never the worker's other sockets.
     */
    private static function standingKey(SocketIdentity $identity): string|null
    {
        $attributes = $identity->attributes;
        ksort($attributes);
        $written = json_encode($attributes);

        return $written === false ? null : $identity->id . "\0" . $written;
    }
}
