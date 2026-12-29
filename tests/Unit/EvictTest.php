<?php

declare(strict_types=1);

/**
 * Eviction takes sockets out of a room at once, on every node, when what the room stood for is
 * gone or one person lost access to it — instead of asking the database about every socket on
 * a timer.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit;

use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Adapter\TableAdapter;
use PHPdot\Realtime\Exception\InvalidTagException;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\Socket;
use PHPdot\Realtime\Tests\Support\FakeRedis;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\ServerRequestInterface;

final class EvictTest extends TestCase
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
    public function everyoneLeavesARoomThatIsGone(string $adapter): void
    {
        $this->start($adapter);
        $this->open(1)->join('posts:p1');
        $this->open(2)->subscribe('posts:p1');
        $this->open(3)->join('posts:p2');
        $this->relay();
        $this->sender->sent = [];

        $this->hub->evict('posts:p1');
        $this->relay();

        self::assertSame(0, $this->hub->room('posts:p1')->count());
        self::assertSame([], $this->hub->adapter()->roomsOf(1));
        self::assertSame([], $this->hub->adapter()->roomsOf(2));
        self::assertSame(['posts:p2'], $this->hub->adapter()->roomsOf(3));

        $this->hub->to('posts:p1')->emit('row.changed');
        $this->relay();

        self::assertSame([], $this->sender->sent, 'nobody is told anything: nobody is left to tell');
        self::assertSame([], $this->sender->disconnected, 'eviction leaves the socket open');
    }

    #[Test]
    #[DataProvider('adapters')]
    public function onlyTheTaggedSocketsLeaveAndTheRestAreToldWhoLeft(string $adapter): void
    {
        $this->start($adapter);
        $mine = $this->open(1);
        $mine->tag('user', 'u1');
        $mine->presence(['member' => 'm1']);
        $mine->join('notes:n1');
        $alsoMine = $this->open(2);
        $alsoMine->tag('user', 'u1');
        $alsoMine->subscribe('notes:n1');
        $theirs = $this->open(3);
        $theirs->tag('user', 'u2');
        $theirs->join('notes:n1');
        $this->relay();
        $this->sender->sent = [];

        $this->hub->evict('notes:n1', 'user', 'u1');
        $this->relay();

        self::assertSame([['fd' => 3, 'presence' => null]], $this->hub->room('notes:n1')->members());
        self::assertSame(
            [['presence:left', ['presence' => ['member' => 'm1'], 'fd' => 1, 'room' => 'notes:n1']]],
            $this->heardBy(3),
            'the one seen there is announced; the silent one just goes',
        );
        self::assertSame([], $this->heardBy(1));
        self::assertSame([], $this->heardBy(2));
    }

    #[Test]
    #[DataProvider('adapters')]
    public function anEvictedSocketKeepsItsOtherRoomsAndCanBeSeenLeavingOnlyOnce(string $adapter): void
    {
        $this->start($adapter);
        $me = $this->open(1);
        $me->tag('user', 'u1');
        $me->join('notes:n1', 'notes:n2');
        $this->open(2)->join('notes:n1');
        $this->relay();

        $this->hub->evict('notes:n1', 'user', 'u1');
        $this->relay();
        $this->sender->sent = [];

        self::assertSame(['notes:n2'], $this->hub->adapter()->roomsOf(1));
        self::assertSame(['notes:n2'], $this->hub->adapter()->seenIn(1));

        $this->hub->handleClose(1);
        $this->relay();

        self::assertSame([], $this->heardBy(2), 'it already left notes:n1; closing does not say so again');
    }

    #[Test]
    #[DataProvider('adapters')]
    public function onePersonLeavesEveryRoomOfAListAndNobodyElseDoes(string $adapter): void
    {
        $this->start($adapter);
        $mine = $this->open(1);
        $mine->tag('user', 'u1');
        $mine->subscribe('folders:f1', 'folders:f2', 'folders:f9');
        $theirs = $this->open(2);
        $theirs->tag('user', 'u2');
        $theirs->subscribe('folders:f1', 'folders:f2');
        $this->relay();

        $this->hub->evict(['folders:f1', 'folders:f2', 'folders:f3'], 'user', 'u1');
        $this->relay();

        self::assertSame(['folders:f9'], $this->hub->adapter()->roomsOf(1));
        self::assertSame(['folders:f1', 'folders:f2'], $this->hub->adapter()->roomsOf(2));

        $this->hub->evict(['folders:f1', 'folders:f2']);
        $this->relay();

        self::assertSame([], $this->hub->adapter()->roomsOf(2), 'with no tag, everyone leaves each of them');
        self::assertSame(['folders:f9'], $this->hub->adapter()->roomsOf(1));
        self::assertSame([], $this->sender->disconnected);
    }

    #[Test]
    public function aListOfRoomsTravelsAsOneMessageAndAnEmptyOneNotAtAll(): void
    {
        $this->start('redis');
        $this->open(1)->subscribe('folders:f1');
        $this->redis->published = [];

        $this->hub->evict(array_map(static fn(int $n): string => "folders:f{$n}", range(1, 2000)));

        self::assertCount(1, $this->redis->published);

        $this->relay();
        self::assertSame([], $this->hub->adapter()->roomsOf(1));

        $this->hub->evict([]);
        self::assertSame([], $this->redis->published);
    }

    #[Test]
    public function everyNodeEvictsItsOwnSockets(): void
    {
        $this->start('redis');
        $otherSender = new FakeSender();
        $other = new Hub(new RedisAdapter(fn(): FakeRedis => $this->redis, $otherSender, 'nodeB'), $otherSender);
        $other->handleOpen(9, self::createStub(ServerRequestInterface::class));
        $other->socket(9)?->join('posts:p1');
        $this->open(1)->join('posts:p1');
        $this->redis->published = [];

        $other->evict('posts:p1');

        self::assertSame(2, $this->hub->room('posts:p1')->count(), 'evicting only publishes; each node acts when it hears it');

        $last = array_last($this->redis->published());
        self::assertNotNull($last);
        $envelope = $last['message'];
        $this->redisAdapter($this->hub)->deliver($envelope);
        $this->redisAdapter($other)->deliver($envelope);

        self::assertSame(0, $this->hub->room('posts:p1')->count());
    }

    #[Test]
    public function theTagValueNeverTravels(): void
    {
        $this->start('redis');
        $this->open(1)->join('notes:n1');
        $this->redis->published = [];

        $this->hub->evict('notes:n1', 'session', 'c2Vzc2lvbi1pZA');

        self::assertStringNotContainsString('c2Vzc2lvbi1pZA', serialize($this->redis->published));
    }

    #[Test]
    public function halfATagIsRefusedRatherThanReadAsEveryone(): void
    {
        $this->start('table');
        $this->open(1)->join('notes:n1');

        try {
            $this->hub->evict('notes:n1', 'user');
            self::fail('A tag with no value evicted someone.');
        } catch (InvalidTagException) {
            self::assertSame(1, $this->hub->room('notes:n1')->count());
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

    private function redisAdapter(Hub $hub): RedisAdapter
    {
        $adapter = $hub->adapter();
        self::assertInstanceOf(RedisAdapter::class, $adapter);

        return $adapter;
    }

    private function open(int $fd): Socket
    {
        $this->hub->handleOpen($fd, self::createStub(ServerRequestInterface::class));
        $socket = $this->hub->socket($fd);
        self::assertNotNull($socket);

        return $socket;
    }

    private function relay(): void
    {
        $adapter = $this->hub->adapter();

        if (!$adapter instanceof RedisAdapter) {
            return;
        }

        while ($this->redis->published !== []) {
            $published = $this->redis->published;
            $this->redis->published = [];

            foreach ($published as $message) {
                $adapter->deliver($message['message']);
            }
        }
    }

    /**
     * @return list<array{string, mixed}>
     */
    private function heardBy(int $fd): array
    {
        $this->relay();

        return array_map(static fn(array $event): array => [$event['event'], self::told($event['event'], $event['data'])], $this->sender->eventsTo($fd));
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
