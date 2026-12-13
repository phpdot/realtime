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
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Sender;

use PHPdot\Container\Attribute\Binds;
use PHPdot\Container\Attribute\Singleton;
use PHPdot\Contracts\Server\ConnectionSenderInterface;

#[Singleton]
#[Binds(ConnectionSenderInterface::class)]
final class ProcessSender implements ConnectionSenderInterface
{
    private ConnectionSenderInterface $sockets;

    public function __construct()
    {
        $this->sockets = new PublishOnly();
    }

    /**
     * Gives this process the way to reach the sockets it holds.
     *
     * @param ConnectionSenderInterface $sockets
     *
     * @return void
     */
    public function reach(ConnectionSenderInterface $sockets): void
    {
        $this->sockets = $sockets;
    }

    public function pushWs(int $fd, string $frame): bool
    {
        return $this->sockets->pushWs($fd, $frame);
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
