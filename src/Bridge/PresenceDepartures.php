<?php

declare(strict_types=1);

/**
 * Tells the rooms, once a second, of the closed sockets whose wait is over and whose person did not come back, so a
 * reload is never shown as a departure. With phpdot/server it runs in every worker with no code in the host; with no
 * wait configured it never arms.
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
use Throwable;

#[ServerListener]
#[Singleton]
final class PresenceDepartures
{
    /**
     * How often what a failing store left of closed sockets is tried again.
     */
    private const int LEFT_OVER_MS = 5000;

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
        if ($this->config->presenceLeaveSeconds > 0) {
            $this->ticker->every(1000, $this->hub->settleDepartures(...));
        }

        $this->ticker->every(self::LEFT_OVER_MS, $this->hub->closeLeftOver(...));
    }

    /**
     * Stops the timer and tells every departure still waiting at once — the worker-exit call: a departure this worker
     * recorded is told by nobody else.
     *
     * @return void
     */
    public function halt(): void
    {
        $this->ticker->halt();

        try {
            $this->hub->settleDepartures(INF);
        } catch (Throwable) {
        }
    }
}
