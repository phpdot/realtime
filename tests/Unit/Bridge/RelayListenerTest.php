<?php

declare(strict_types=1);

/**
 * The relay subscribes only where broadcasts travel through Redis.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit\Bridge;

use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Adapter\RedisSubscriber;
use PHPdot\Realtime\Adapter\TableAdapter;
use PHPdot\Realtime\Bridge\RelayListener;
use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Contract\Adapter;
use PHPdot\Realtime\Contract\RedisSubscription;
use PHPdot\Realtime\Tests\Support\FakeContainer;
use PHPdot\Realtime\Tests\Support\FakeRedis;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPdot\Server\Event\WorkerStarted;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use RuntimeException;
use Swoole\Coroutine;

use function Swoole\Coroutine\run;

final class RelayListenerTest extends TestCase
{
    private int $subscriptions = 0;

    #[Test]
    public function itSubscribesWhenTheConfigNamesTheRedisAdapter(): void
    {
        $adapter = $this->redisAdapter();

        $this->started([
            RealtimeConfig::class => new RealtimeConfig(adapter: 'redis'),
            Adapter::class => $adapter,
            RedisSubscriber::class => $this->subscriber($adapter),
        ]);

        self::assertGreaterThanOrEqual(1, $this->subscriptions);
    }

    #[Test]
    public function itStaysOutWhenTheConfigNamesTheTableAdapter(): void
    {
        $this->started([
            RealtimeConfig::class => new RealtimeConfig(),
            Adapter::class => new TableAdapter(new FakeSender(), 16, 16),
            RedisSubscriber::class => $this->subscriber($this->redisAdapter()),
        ]);

        self::assertSame(0, $this->subscriptions, 'a subscriber left bound is not a reason to relay');
    }

    /**
     * @param array<string, object> $services
     */
    private function started(array $services): void
    {
        $listener = new RelayListener(new FakeContainer($services));
        $event = new ReflectionClass(WorkerStarted::class)->newInstanceWithoutConstructor();

        run(static function () use ($listener, $event, $services): void {
            $listener($event);
            Coroutine::sleep(0.02);

            $subscriber = $services[RedisSubscriber::class] ?? null;

            if ($subscriber instanceof RedisSubscriber) {
                $subscriber->stop();
            }
        });
    }

    private function redisAdapter(): RedisAdapter
    {
        $redis = new FakeRedis();

        return new RedisAdapter(static fn(): FakeRedis => $redis, new FakeSender(), 'nodeA');
    }

    private function subscriber(RedisAdapter $adapter): RedisSubscriber
    {
        return new RedisSubscriber(
            $adapter,
            function (): RedisSubscription {
                $this->subscriptions++;

                throw new RuntimeException('no store in this test');
            },
            static function (): void {
                Coroutine::sleep(0.5);
            },
        );
    }
}
