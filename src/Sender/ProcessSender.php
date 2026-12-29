<?php

declare(strict_types=1);

/**
 * The sender of whatever process this is. It publishes only, until the process turns out to
 * be a worker that holds sockets and is given the way to reach them.
 *
 * A process cannot know in advance which of the two it is: the same container is built for a
 * console command and for the server's master before it forks. The server tells a worker it
 * started; that is when {@see self::reach()} is called.
 *
 * Every frame leaves the process here, so here it takes the line's encoding ({@see Wire}): a frame given as JSON goes
 * out as JSON text or as packed MessagePack in a binary frame.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Sender;

use Closure;
use PHPdot\Container\Attribute\Binds;
use PHPdot\Container\Attribute\Singleton;
use PHPdot\Contracts\Server\ConnectionSenderInterface;
use PHPdot\Realtime\Contract\ReceiveTimes;
use PHPdot\Realtime\Wire;

#[Singleton]
#[Binds(ConnectionSenderInterface::class)]
final class ProcessSender implements ConnectionSenderInterface, ReceiveTimes
{
    private ConnectionSenderInterface $sockets;

    /**
     * @var (Closure(int): (float|null))|null
     */
    private Closure|null $lastReceived = null;

    /**
     * @param Wire $wire The line's encoding
     */
    public function __construct(private readonly Wire $wire = new Wire())
    {
        $this->sockets = new PublishOnly();
    }

    /**
     * Gives this process the way to reach the sockets it holds.
     *
     * @param ConnectionSenderInterface $sockets
     * @param (Closure(int): (float|null))|null $lastReceived When the last bytes came from a socket ({@see ReceiveTimes});
     *                                                        without it only its messages show that a page is there
     *
     * @return void
     */
    public function reach(ConnectionSenderInterface $sockets, Closure|null $lastReceived = null): void
    {
        $this->sockets = $sockets;
        $this->lastReceived = $lastReceived;
    }

    public function lastReceived(int $fd): float|null
    {
        return $this->lastReceived === null ? null : ($this->lastReceived)($fd);
    }

    /**
     * Push a frame in the line's encoding: $frame is the JSON of Event::encode. A payload already encoded for the
     * line is pushed as given with $binary true.
     */
    public function pushWs(int $fd, string $frame, bool $binary = false): bool
    {
        if ($binary) {
            return $this->sockets->pushWs($fd, $frame, true);
        }

        return $this->sockets->pushWs($fd, $this->wire->send($frame), $this->wire->binary());
    }

    public function pingWs(int $fd): bool
    {
        return $this->sockets->pingWs($fd);
    }

    public function disconnect(int $fd, int $code = 1000, string $reason = ''): bool
    {
        return $this->sockets->disconnect($fd, $code, $reason);
    }

    public function exists(int $fd): bool
    {
        return $this->sockets->exists($fd);
    }
}
