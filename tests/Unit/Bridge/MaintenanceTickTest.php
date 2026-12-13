<?php

declare(strict_types=1);

/**
 * Worker 0 keeps the cluster; a halt leaves no timer behind; a failed beat is logged.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit\Bridge;

use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Bridge\MaintenanceTick;
use PHPdot\Realtime\Maintenance\ClusterMaintenance;
use PHPdot\Realtime\Tests\Support\FakeContainer;
use PHPdot\Realtime\Tests\Support\FakeRedis;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPdot\Realtime\Tests\Support\RecordingTracer;
use PHPdot\Server\Event\WorkerStarted;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use ReflectionProperty;
use RuntimeException;
use Swoole\Coroutine;

use function Swoole\Coroutine\run;

use Swoole\Timer;

final class MaintenanceTickTest extends TestCase
{
    #[Test]
    public function haltedRightAfterABeatItLeavesNoTimerToHoldTheExitingWorker(): void
    {
        $tick = new MaintenanceTick(new ClusterMaintenance(
            new RedisAdapter(static fn(): FakeRedis => new FakeRedis(), new FakeSender(), 'nodeA'),
            heartbeatIntervalMs: 10,
            reapIntervalMs: 10,
        ));
        $left = -1;
        $armed = 0;

        run(static function () use ($tick, &$left, &$armed): void {
            $tick(self::workerStarted(0));
            Coroutine::sleep(0.035);
            $armed = iterator_count(Timer::list());
            $tick->halt();
            $left = iterator_count(Timer::list());
        });

        self::assertGreaterThan(0, $armed);
        self::assertSame(0, $left);
    }

    #[Test]
    public function onlyTheFirstWorkerKeepsTheCluster(): void
    {
        $tick = new MaintenanceTick(new ClusterMaintenance(
            new RedisAdapter(static fn(): FakeRedis => new FakeRedis(), new FakeSender(), 'nodeA'),
        ));
        $armed = -1;

        run(static function () use ($tick, &$armed): void {
            $tick(self::workerStarted(3));
            $armed = iterator_count(Timer::list());
            $tick->halt();
        });

        self::assertSame(0, $armed);
    }

    #[Test]
    public function aBeatThatFailsIsLoggedAndTheTickGoesOn(): void
    {
        $tracer = new RecordingTracer();
        $tick = new MaintenanceTick(
            new ClusterMaintenance(new RedisAdapter(static fn(): FakeRedis => new FakeRedis(), new FakeSender(), 'nodeA')),
            new FakeContainer([TracerInterface::class => $tracer]),
        );

        $tick->beat('reap', static function (): void {
            throw new RuntimeException('the store is gone');
        });

        self::assertSame(['realtime.maintenance_failed'], array_column($tracer->logs, 'message'));
        self::assertSame('realtime', $tracer->logs[0]['channel']);
        self::assertSame('reap', $tracer->logs[0]['context']['beat'] ?? null);
    }

    private static function workerStarted(int $workerId): WorkerStarted
    {
        $event = new ReflectionClass(WorkerStarted::class)->newInstanceWithoutConstructor();
        new ReflectionProperty($event, 'workerId')->setValue($event, $workerId);

        return $event;
    }
}
