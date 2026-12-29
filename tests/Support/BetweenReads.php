<?php

declare(strict_types=1);

/**
 * An adapter that lets something happen between the first and the second thing that is asked of it about a room: what
 * another worker does while this one waits for its answer.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Support;

use Closure;
use PHPdot\Realtime\Contract\Adapter;

final class BetweenReads implements Adapter
{
    public bool $isDone = false;

    /**
     * @param Closure(): mixed $meanwhile
     */
    public function __construct(
        private readonly Adapter $adapter,
        private readonly Closure $meanwhile,
    ) {}

    public function waitedFor(string $room): array
    {
        $waited = $this->adapter->waitedFor($room);

        if (!$this->isDone) {
            $this->isDone = true;
            ($this->meanwhile)();
        }

        return $waited;
    }

    public function look(array $rooms, string $waiting): array
    {
        return $this->adapter->look($rooms, $waiting);
    }

    public function add(int $fd, array $rooms, bool $seen = false): void
    {
        $this->adapter->add($fd, $rooms, $seen);
    }

    public function del(int $fd, array $rooms): void
    {
        $this->adapter->del($fd, $rooms);
    }

    public function delAll(int $fd): void
    {
        $this->adapter->delAll($fd);
    }

    public function broadcast(string $jsonFrame, array $rooms, array $exceptFds): void
    {
        $this->adapter->broadcast($jsonFrame, $rooms, $exceptFds);
    }

    public function send(int $fd, string $jsonFrame): void
    {
        $this->adapter->send($fd, $jsonFrame);
    }

    public function members(array $rooms): array
    {
        return $this->adapter->members($rooms);
    }

    public function count(array $rooms): int
    {
        return $this->adapter->count($rooms);
    }

    public function show(int $fd, array $presence): void
    {
        $this->adapter->show($fd, $presence);
    }

    public function presenceOf(int $fd): null|array
    {
        return $this->adapter->presenceOf($fd);
    }

    public function seenIn(int $fd): array
    {
        return $this->adapter->seenIn($fd);
    }

    public function roomsOf(int $fd): array
    {
        return $this->adapter->roomsOf($fd);
    }

    public function tag(int $fd, string $tag): void
    {
        $this->adapter->tag($fd, $tag);
    }

    public function tagged(string $tag): array
    {
        return $this->adapter->tagged($tag);
    }

    public function closeTagged(string $tag, int $code, string $reason): void
    {
        $this->adapter->closeTagged($tag, $code, $reason);
    }

    public function evict(array $rooms, null|string $tag): void
    {
        $this->adapter->evict($rooms, $tag);
    }

    public function depart(string $room, string $person, int $fd, null|array $presence, int $seconds): bool
    {
        return $this->adapter->depart($room, $person, $fd, $presence, $seconds);
    }

    public function returned(string $room, string $person): bool
    {
        return $this->adapter->returned($room, $person);
    }

    public function departed(string $room, string $person, int $fd): bool
    {
        return $this->adapter->departed($room, $person, $fd);
    }
}
