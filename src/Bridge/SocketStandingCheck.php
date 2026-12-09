<?php

declare(strict_types=1);

/**
 * Asks, at an interval, which of this worker's socket identities no longer stand, and closes
 * their sockets.
 *
 * It is a safety net: a sign-out closes its sockets at once through a tag. This catches what
 * nothing announced — a session that expired on its own, an account disabled elsewhere. The
 * question goes to whatever the host bound to {@see SocketStandingInterface}, once per round
 * for every identity together; with nothing bound, the check never runs. A round that fails
 * closes nobody.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Bridge;

use PHPdot\Container\Attribute\Singleton;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\Contracts\Realtime\SocketStandingInterface;
use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Hub;
use PHPdot\Server\Attribute\ServerListener;
use PHPdot\Server\Event\WorkerStarted;
use Psr\Container\ContainerInterface;
use Throwable;

#[ServerListener]
#[Singleton]
final class SocketStandingCheck
{
    public const int ENDED = 4401;

    private readonly Ticker $ticker;

    public function __construct(
        private readonly Hub $hub,
        private readonly RealtimeConfig $config,
        private readonly ContainerInterface|null $container,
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
     * Whether the host bound something to ask.
     *
     * @return bool
     */
    public function required(): bool
    {
        return $this->container?->has(SocketStandingInterface::class) === true;
    }

    /**
     * Arms the timer, when there is something to ask.
     *
     * @return void
     */
    public function start(): void
    {
        if ($this->required()) {
            $this->ticker->every($this->config->standingSeconds * 1000, $this->beat(...));
        }
    }

    /**
     * One round.
     *
     * @return int How many sockets were closed
     */
    public function beat(): int
    {
        $standing = $this->required() ? $this->container?->get(SocketStandingInterface::class) : null;

        if (!$standing instanceof SocketStandingInterface) {
            return 0;
        }

        try {
            return $this->hub->closeRevoked($standing, self::ENDED, 'standing ended');
        } catch (Throwable $failure) {
            $this->tracer()?->channel('realtime')->error('realtime.standing_failed', [
                'exception' => $failure::class,
                'message' => $failure->getMessage(),
            ]);

            return 0;
        }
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

    private function tracer(): TracerInterface|null
    {
        $tracer = $this->container?->has(TracerInterface::class) === true ? $this->container->get(TracerInterface::class) : null;

        return $tracer instanceof TracerInterface ? $tracer : null;
    }
}
