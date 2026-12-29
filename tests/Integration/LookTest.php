<?php

declare(strict_types=1);

/**
 * Who of many people is here, asked of a real Redis over a lent connection: in one transaction, whatever their number.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Integration;

use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Bridge\RedisConnectionCommands;
use PHPdot\Realtime\Contract\RedisCommands;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\Socket;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPdot\Realtime\Wire;
use PHPdot\Redis\Config\RedisConfig;
use PHPdot\Redis\RedisConnection;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\ServerRequestInterface;
use RuntimeException;
use Throwable;

#[Group('integration')]
final class LookTest extends TestCase
{
    private const string ROOM = 'workspace.w1';

    private RedisConnection $real;

    private RedisConnection $lent;

    private string $prefix = '';

    private int $borrowed = 0;

    private Hub $hub;

    protected function setUp(): void
    {
        [$host, $port] = [getenv('REDIS_HOST'), getenv('REDIS_PORT')];
        $config = new RedisConfig(host: is_string($host) && $host !== '' ? $host : '127.0.0.1', port: is_string($port) && $port !== '' ? (int) $port : 6380);
        $this->real = new RedisConnection($config);

        try {
            $this->real->connect();
        } catch (Throwable $down) {
            self::markTestSkipped('Redis is not there: ' . $down->getMessage());
        }

        $this->prefix = 'rt-look-' . bin2hex(random_bytes(6));
        $this->lent = $lent = RedisConnection::lent($config, function (): RedisConnection {
            $this->borrowed++;

            return $this->real;
        }, static function (RedisConnection $connection): void {}, static fn(): null => null);
        $sender = new FakeSender();
        $this->hub = new Hub(new RedisAdapter(static fn(): RedisConnectionCommands => new RedisConnectionCommands(static fn(): RedisConnection => $lent), $sender, 'node-a', $this->prefix), $sender, new Wire(), 5, 'member');
    }

    protected function tearDown(): void
    {
        if ($this->prefix !== '') {
            $client = $this->real->getClient();
            $keys = $client->keys($this->prefix . ':*');

            if (is_array($keys) && $keys !== []) {
                $client->del($keys);
            }

            $this->real->close();
        }
    }

    #[Test]
    public function howeverManyRoomsALineEntersItIsOneTripToReadAndOneToWrite(): void
    {
        $lines = new RedisAdapter(fn(): RedisConnectionCommands => new RedisConnectionCommands(fn(): RedisConnection => $this->lent), new FakeSender(), 'node-b', $this->prefix);
        $rooms = ['one', 'two', 'three', 'four', 'five'];
        $this->borrowed = 0;

        $lines->add(7, $rooms, true);
        self::assertSame(2, $this->borrowed);
        self::assertSame($rooms, $lines->roomsOf(7));
        self::assertSame($rooms, $lines->seenIn(7));
        self::assertSame(1, $lines->count(['three']));

        $this->borrowed = 0;
        $lines->del(7, ['two', 'three']);
        self::assertSame(2, $this->borrowed);
        self::assertSame(['one', 'four', 'five'], $lines->roomsOf(7));
        self::assertSame(0, $lines->count(['three']));

        $this->borrowed = 0;
        $lines->delAll(7);
        self::assertSame(2, $this->borrowed);
        self::assertSame([], $lines->roomsOf(7));
        self::assertSame(0, $lines->count(['one']));
        self::assertSame([], $this->real->getClient()->keys($this->prefix . ':*node-b*'));
    }

    #[Test]
    public function whatFailsWhileItIsWrittenSendsNothingAndLeavesNothingOpen(): void
    {
        $commands = new RedisConnectionCommands(fn(): RedisConnection => $this->lent);

        try {
            $commands->inOneTrip(function (RedisCommands $redis): void {
                $redis->hSet($this->prefix . ':half', 'a', '1');

                throw new RuntimeException('no');
            });
            self::fail('it went on');
        } catch (RuntimeException) {
        }

        self::assertSame([], $commands->hGetAll($this->prefix . ':half'));
    }

    #[Test]
    public function thoseInTheirOwnRoomAndThoseStillWaitedForAreHereInOneTrip(): void
    {
        $this->open(1, 'm1');
        $this->open(2, 'm2');
        $this->open(3, 'm3');
        $this->hub->handleClose(2);
        $this->borrowed = 0;

        $here = $this->hub->whoIsHere(['m1' => 'member.m1', 'm2' => 'member.m2', 'm3' => 'member.m3', 'm4' => 'member.m4'], self::ROOM);

        self::assertSame(['m1', 'm2', 'm3'], $here->people);
        self::assertSame(1, $this->borrowed);

        $this->hub->settleDepartures(INF);
        self::assertSame(['m1', 'm3'], $this->hub->whoIsHere(['m1' => 'member.m1', 'm2' => 'member.m2', 'm3' => 'member.m3'], self::ROOM)->people);
    }

    #[Test]
    public function aHundredPeopleAreOneTripToo(): void
    {
        $this->open(1, 'm99');
        $this->borrowed = 0;
        $people = [];

        for ($one = 0; $one < 100; $one++) {
            $people['m' . $one] = 'member.m' . $one;
        }

        self::assertSame(['m99'], $this->hub->whoIsHere($people, self::ROOM)->people);
        self::assertSame(1, $this->borrowed);
    }

    private function open(int $fd, string $member): Socket
    {
        $this->hub->handleOpen($fd, self::createStub(ServerRequestInterface::class));
        $socket = $this->hub->socket($fd);
        self::assertNotNull($socket);
        $socket->presence(['member' => $member]);
        $socket->subscribe('member.' . $member);
        $socket->appear(self::ROOM);

        return $socket;
    }
}
