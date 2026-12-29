<?php

declare(strict_types=1);

/**
 * Each worker pings its sockets and closes the ones that went silent, with no code in the host.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit\Bridge;

use PHPdot\Realtime\Adapter\TableAdapter;
use PHPdot\Realtime\Bridge\SocketHeartbeat;
use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Exception\InvalidConfigurationException;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\ServerRequestInterface;
use Swoole\Coroutine;

use function Swoole\Coroutine\run;

final class SocketHeartbeatTest extends TestCase
{
    private FakeSender $sender;

    private Hub $hub;

    protected function setUp(): void
    {
        $this->sender = new FakeSender();
        $this->hub = new Hub(new TableAdapter($this->sender, 64, 64, maxDepartures: 64), $this->sender);

        foreach ([1, 2] as $fd) {
            $this->hub->handleOpen($fd, self::createStub(ServerRequestInterface::class));
        }
    }

    #[Test]
    public function aBeatClosesTheSilentAndPingsTheRest(): void
    {
        $this->hub->touch(1, microtime(true) - 31);

        new SocketHeartbeat($this->hub, new RealtimeConfig())->beat();

        self::assertSame([['fd' => 1, 'code' => 1001, 'reason' => 'heartbeat timeout']], $this->sender->disconnected);
        self::assertSame([2], $this->sender->pinged);
    }

    #[Test]
    public function theSilenceAllowedComesFromConfig(): void
    {
        $this->hub->touch(1, microtime(true) - 31);

        new SocketHeartbeat($this->hub, new RealtimeConfig(silentAfterSeconds: 60))->beat();

        self::assertSame([], $this->sender->disconnected);
    }

    #[Test]
    public function onceStartedItBeatsOnItsOwnUntilHalted(): void
    {
        $this->hub->touch(1, microtime(true) - 31);
        $heartbeat = new SocketHeartbeat($this->hub, new RealtimeConfig(heartbeatSeconds: 1));

        run(function () use ($heartbeat): void {
            $heartbeat->start();
            Coroutine::sleep(1.1);
            $heartbeat->halt();
            $pinged = count($this->sender->pinged);
            Coroutine::sleep(1.1);

            self::assertSame($pinged, count($this->sender->pinged));
        });

        self::assertSame([1], array_column($this->sender->disconnected, 'fd'));
    }

    #[Test]
    public function theIntervalsMustMakeSense(): void
    {
        $this->expectException(InvalidConfigurationException::class);

        new RealtimeConfig(heartbeatSeconds: 30, silentAfterSeconds: 30);
    }
}
