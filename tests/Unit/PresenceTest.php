<?php

declare(strict_types=1);

/**
 * Presence is what a socket chooses to show the rooms it joined: set by the application, kept
 * in one place, and told to the room when it changes or when the socket is gone.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit;

use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Adapter\TableAdapter;
use PHPdot\Realtime\Exception\InvalidPresenceException;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\Socket;
use PHPdot\Realtime\Tests\Support\FakeRedis;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\ServerRequestInterface;

final class PresenceTest extends TestCase
{
    private FakeSender $sender;

    private FakeRedis $redis;

    private Hub $hub;

    protected function setUp(): void
    {
        $this->sender = new FakeSender();
        $this->redis = new FakeRedis();
    }

    /**
     * @return array<string, array{string}>
     */
    public static function adapters(): array
    {
        return ['one node' => ['table'], 'a cluster' => ['redis']];
    }

    #[Test]
    #[DataProvider('adapters')]
    public function aRoomIsToldWhoIsHereWhoJoinedAndWhoLeft(string $adapter): void
    {
        $this->start($adapter);
        $first = $this->open(1);
        $first->presence(['member' => 'm1']);
        $first->join('posts:p1');
        $second = $this->open(2);
        $second->presence(['member' => 'm2']);
        $second->join('posts:p1');
        $second->leave('posts:p1');

        self::assertSame(
            [
                ['presence:here', ['members' => [], 'room' => 'posts:p1']],
                ['presence:joined', ['presence' => ['member' => 'm2'], 'fd' => 2, 'room' => 'posts:p1']],
                ['presence:left', ['presence' => ['member' => 'm2'], 'fd' => 2, 'room' => 'posts:p1']],
            ],
            $this->heardBy(1),
        );
        self::assertSame(
            [['presence:here', ['members' => [['member' => 'm1']], 'room' => 'posts:p1']]],
            $this->heardBy(2),
        );
    }

    #[Test]
    #[DataProvider('adapters')]
    public function anUpdateIsMergedAndReachesEveryRoomTheSocketIsSeenIn(string $adapter): void
    {
        $this->start($adapter);
        $me = $this->open(1);
        $me->presence(['member' => 'm1', 'away' => false]);
        $me->join('posts:p1', 'posts:p2');
        $me->subscribe('u:7');
        $this->open(2)->join('posts:p1');
        $this->open(3)->join('posts:p2');
        $this->open(4)->subscribe('u:7');

        $me->presence(['away' => true]);

        $updated = ['presence' => ['member' => 'm1', 'away' => true], 'fd' => 1];
        self::assertSame(['presence:updated', [...$updated, 'room' => 'posts:p1']], $this->lastHeardBy(2));
        self::assertSame(['presence:updated', [...$updated, 'room' => 'posts:p2']], $this->lastHeardBy(3));
        self::assertSame([], $this->heardBy(4), 'a silent subscription is no place to be seen');
        self::assertNotContains('presence:updated', array_column($this->heardBy(1), 0));
        self::assertSame(['member' => 'm1', 'away' => true], $me->shown());
    }

    #[Test]
    #[DataProvider('adapters')]
    public function whoIsInARoomIsReadWithWhatTheyShowNow(string $adapter): void
    {
        $this->start($adapter);
        $me = $this->open(1);
        $me->presence(['member' => 'm1', 'away' => false]);
        $me->join('posts:p1');
        $me->subscribe('ws:w1');
        $this->open(2)->subscribe('ws:w1');

        $me->presence(['away' => true]);

        self::assertSame(
            [['fd' => 1, 'presence' => ['member' => 'm1', 'away' => true]]],
            $this->hub->room('posts:p1')->members(),
        );
        self::assertSame(
            [['fd' => 1, 'presence' => ['member' => 'm1', 'away' => true]], ['fd' => 2, 'presence' => null]],
            $this->hub->room('ws:w1')->members(),
        );
    }

    #[Test]
    #[DataProvider('adapters')]
    public function aSocketThatShowsNothingIsStillCounted(string $adapter): void
    {
        $this->start($adapter);
        $this->open(1)->join('posts:p1');
        $this->open(2)->join('posts:p1');

        self::assertSame(2, $this->hub->room('posts:p1')->count());
        self::assertSame(['presence:joined', ['presence' => null, 'fd' => 2, 'room' => 'posts:p1']], $this->lastHeardBy(1));
        self::assertNull($this->hub->socket(1)?->shown());
    }

    #[Test]
    #[DataProvider('adapters')]
    public function closingTellsOnlyTheRoomsTheSocketWasSeenIn(string $adapter): void
    {
        $this->start($adapter);
        $me = $this->open(1);
        $me->presence(['member' => 'm1']);
        $me->join('posts:p1');
        $me->subscribe('u:7');
        $this->open(2)->join('posts:p1');
        $this->open(3)->subscribe('u:7');

        $this->hub->handleClose(1);

        self::assertSame(
            ['presence:left', ['presence' => ['member' => 'm1'], 'fd' => 1, 'room' => 'posts:p1']],
            $this->lastHeardBy(2),
        );
        self::assertSame([], $this->heardBy(3));
        self::assertSame([['fd' => 2, 'presence' => null]], $this->hub->room('posts:p1')->members());
    }

    #[Test]
    #[DataProvider('adapters')]
    public function leavingARoomStopsUpdatesToIt(string $adapter): void
    {
        $this->start($adapter);
        $me = $this->open(1);
        $me->join('posts:p1');
        $this->open(2)->join('posts:p1');
        $me->leave('posts:p1');

        $me->presence(['member' => 'm1']);

        self::assertSame('presence:left', $this->lastHeardBy(2)[0] ?? null);
    }

    #[Test]
    public function presenceIsKeptOncePerConnectionNeverCopiedIntoRooms(): void
    {
        $this->start('redis');
        $me = $this->open(1);
        $me->presence(['member' => 'm1']);
        $me->join('posts:p1');
        $me->subscribe('ws:w1');

        $rooms = serialize([$this->redis->hashes['rt:room:posts:p1'] ?? null, $this->redis->hashes['rt:room:ws:w1'] ?? null]);

        self::assertStringNotContainsString('m1', $rooms);
        self::assertSame(['member' => 'm1'], $this->hub->adapter()->presenceOf(1));
    }

    #[Test]
    public function aDeadNodesSocketsLeaveTheRoomsTheyWereSeenIn(): void
    {
        $this->start('redis');
        $deadSender = new FakeSender();
        $dead = new Hub(new RedisAdapter(fn(): FakeRedis => $this->redis, $deadSender, 'dead-node'), $deadSender);
        $dead->handleOpen(7, self::createStub(ServerRequestInterface::class));
        $ghost = $dead->socket(7);
        self::assertNotNull($ghost);
        $ghost->presence(['member' => 'm7']);
        $ghost->join('posts:p1');
        $ghost->subscribe('u:7');
        $this->open(1)->join('posts:p1');
        $this->open(2)->subscribe('u:7');
        $this->redis->sAdd('rt:nodes', 'dead-node');
        $this->redis->published = [];
        $this->sender->sent = [];

        $adapter = $this->hub->adapter();
        self::assertInstanceOf(RedisAdapter::class, $adapter);
        self::assertSame(1, $adapter->reap());
        $this->relayAll();

        self::assertSame(
            [['presence:left', ['presence' => ['member' => 'm7'], 'fd' => 7, 'room' => 'posts:p1']]],
            $this->heardBy(1),
        );
        self::assertSame([], $this->heardBy(2));
        self::assertSame([['fd' => 1, 'presence' => null]], $this->hub->room('posts:p1')->members());
    }

    #[Test]
    public function theTableRefusesPresenceItHasNoRoomFor(): void
    {
        $this->start('table');
        $me = $this->open(1);
        $me->presence(['member' => 'm1']);

        try {
            $me->presence(['bio' => str_repeat('x', 2000)]);
            self::fail('Presence that does not fit was accepted.');
        } catch (InvalidPresenceException) {
            self::assertSame(['member' => 'm1'], $this->hub->adapter()->presenceOf(1));
            self::assertSame(['member' => 'm1'], $me->shown());
        }
    }

    private function start(string $adapter): void
    {
        $this->hub = new Hub(
            $adapter === 'table'
                ? new TableAdapter($this->sender, 64, 64, maxDepartures: 64)
                : new RedisAdapter(fn(): FakeRedis => $this->redis, $this->sender, 'nodeA'),
            $this->sender,
        );
    }

    private function open(int $fd): Socket
    {
        $this->hub->handleOpen($fd, self::createStub(ServerRequestInterface::class));
        $socket = $this->hub->socket($fd);
        self::assertNotNull($socket);

        return $socket;
    }

    private function relayAll(): void
    {
        $adapter = $this->hub->adapter();

        if (!$adapter instanceof RedisAdapter) {
            return;
        }

        $published = $this->redis->published;
        $this->redis->published = [];

        foreach ($published as $message) {
            $adapter->deliver($message['message']);
        }
    }

    /**
     * @return list<array{string, mixed}>
     */
    private function heardBy(int $fd): array
    {
        $this->relayAll();

        return array_map(static fn(array $event): array => [$event['event'], self::told($event['event'], $event['data'])], $this->sender->eventsTo($fd));
    }

    /**
     * @return array{string, mixed}|array{}
     */
    private function lastHeardBy(int $fd): array
    {
        $heard = $this->heardBy($fd);

        return $heard === [] ? [] : $heard[array_key_last($heard)];
    }

    /**
     * The moment each coming, going and change is told with is an instant; what is compared is the rest.
     *
     * @param mixed $data
     */
    private static function told(string $event, mixed $data): mixed
    {
        if (in_array($event, ['presence:joined', 'presence:left', 'presence:updated'], true)) {
            self::assertIsArray($data);
            self::assertIsString($data['at'] ?? null);
            self::assertMatchesRegularExpression('/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$/', $data['at']);
            unset($data['at']);
        }

        return $data;
    }
}
