<?php

declare(strict_types=1);

/**
 * Runs the cluster's membership maintenance — node heartbeat and peer
 * reaping — on the timers {@see ClusterMaintenance} states its intervals for.
 *
 * Without it, membership from an ungraceful exit accumulates forever: the
 * maintenance class ships the logic and nothing in the package ever calls
 * it. Worker 0 only — one node entry, one reaper, not one per worker.
 *
 * Each beat runs in its OWN coroutine with a watchdog, and {@see
 * MaintenanceHalt} clears the timers AND cancels the in-flight beat: socket
 * work parked on an unanswering peer outlives every configured timeout
 * under the coroutine hooks, and a parked beat holds the worker drain for
 * its full window no matter who clears which timer.
 *
 * Discovers nothing on its own: the host binds `ClusterMaintenance::class`
 * (over a MultiNodeAdapter), and this listener runs what was bound. A
 * single-node TableAdapter never reaches a timer.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Bridge;

use Closure;
use PHPdot\Container\Attribute\Singleton;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\Realtime\Maintenance\ClusterMaintenance;
use PHPdot\Server\Attribute\ServerListener;
use PHPdot\Server\Event\WorkerStarted;
use Psr\Container\ContainerInterface;
use Throwable;

#[ServerListener]
#[Singleton]
final class MaintenanceTick
{
    /**
     * Wall-clock bound on one beat — the watchdog cancels what a parked
     * socket read would otherwise hold forever.
     */
    private const int BEAT_LIMIT_MS = 5000;

    /**
     * Runs each beat as a cancellable coroutine and clears its watchdog when the beat ends or the worker exits.
     */
    private readonly Ticker $ticker;

    /**
     * @param ClusterMaintenance $maintenance The heartbeat and the reap
     * @param ContainerInterface|null $container Gives the tracer a failed beat is logged to, when one is bound
     */
    public function __construct(
        private readonly ClusterMaintenance $maintenance,
        private readonly ContainerInterface|null $container = null,
    ) {
        $this->ticker = new Ticker(self::BEAT_LIMIT_MS);
    }

    /**
     * @param WorkerStarted $event The lifecycle event
     *
     * @return void
     */
    public function __invoke(WorkerStarted $event): void
    {
        if ($event->workerId !== 0 || !$this->maintenance->required()) {
            return;
        }

        $heartbeat = fn() => $this->beat('heartbeat', $this->maintenance->heartbeat(...));

        /**
         * At once too: only a registered node is ever cleared, so one that ended before its first interval was over
         * would leave its sockets in their rooms for ever.
         */
        $this->ticker->once($heartbeat);
        $this->ticker->every($this->maintenance->heartbeatIntervalMs(), $heartbeat);
        $this->ticker->every($this->maintenance->reapIntervalMs(), fn() => $this->beat('reap', $this->maintenance->reap(...)));
    }

    /**
     * One beat. A failure is logged, not thrown: the timer keeps beating, and an unreachable store shows in the log
     * rather than nowhere.
     *
     * @param string $name heartbeat or reap
     * @param Closure(): mixed $work The maintenance call
     *
     * @return void
     */
    public function beat(string $name, Closure $work): void
    {
        try {
            $work();
        } catch (Throwable $failure) {
            $this->tracer()?->channel('realtime')->error('realtime.maintenance_failed', [
                'beat' => $name,
                'exception' => $failure::class,
                'message' => $failure->getMessage(),
            ]);
        }
    }

    /**
     * Cancel the timers, their watchdogs AND the in-flight beats — the worker-exit call.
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
