<?php

declare(strict_types=1);

/**
 * Pings this worker's sockets and closes the ones that went silent.
 *
 * A laptop asleep or a dropped network leaves a half-open connection that holds memory and
 * rooms until something notices. Every worker runs this — each owns its own sockets — at the
 * intervals {@see RealtimeConfig} states. The host writes nothing.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Bridge;

use PHPdot\Container\Attribute\Singleton;
use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Hub;
use PHPdot\Server\Attribute\ServerListener;
use PHPdot\Server\Event\WorkerStarted;

#[ServerListener]
#[Singleton]
final class SocketHeartbeat
{
    private readonly Ticker $ticker;

    public function __construct(
        private readonly Hub $hub,
        private readonly RealtimeConfig $config,
    ) {
        $this->ticker = new Ticker();
    }

    /**
     * @param WorkerStarted $event The lifecycle event
     *
     * @return void
     */
    public function __invoke(WorkerStarted $event): void
    {
        $this->start();
    }

    /**
     * Arms the timer.
     *
     * @return void
     */
    public function start(): void
    {
        $this->ticker->every($this->config->heartbeatSeconds * 1000, $this->beat(...));
    }

    /**
     * One round: close the silent, ping the rest.
     *
     * @return int How many sockets were closed
     */
    public function beat(): int
    {
        return $this->hub->heartbeat($this->config->silentAfterSeconds);
    }

    /**
     * Stops the timer and the round in flight — the worker-exit call.
     *
     * @return void
     */
    public function halt(): void
    {
        $this->ticker->halt();
    }
}
