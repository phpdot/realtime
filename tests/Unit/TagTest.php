<?php

declare(strict_types=1);

/**
 * A socket is tagged with what may close it later — its session, the room it is a guest of —
 * and the tag is kept only as a hash: the value never reaches the store, a key name or the relay.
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
use PHPdot\Realtime\Tag;
use PHPdot\Realtime\Tests\Support\FakeRedis;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\ServerRequestInterface;

final class TagTest extends TestCase
{
    private const string SESSION = 'c2Vzc2lvbi1pZC10aGF0LW11c3Qtbm90LWxlYWs';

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
    public function closingATagClosesEverySocketThatCarriesItAndNoOther(string $adapter): void
    {
        $this->start($adapter);
        $this->open(1)->tag('session', self::SESSION);
        $this->open(2)->tag('session', self::SESSION);
        $this->open(3)->tag('session', 'another-session');
        $this->open(4)->tag('guest', self::SESSION);
        $this->open(5);

        $this->hub->closeTagged('session', self::SESSION, 4401, 'signed out');
        $this->relay();

        self::assertSame(
            [['fd' => 1, 'code' => 4401, 'reason' => 'signed out'], ['fd' => 2, 'code' => 4401, 'reason' => 'signed out']],
            $this->closed(),
        );
    }

    #[Test]
    #[DataProvider('adapters')]
    public function aSocketMayCarrySeveralTags(string $adapter): void
    {
        $this->start($adapter);
        $socket = $this->open(1);
        $socket->tag('session', self::SESSION);
        $socket->tag('guest', 'posts:p1');
        $this->open(2)->tag('guest', 'posts:p1');

        $this->hub->closeTagged('guest', 'posts:p1');
        $this->relay();

        self::assertSame([1, 2], array_column($this->closed(), 'fd'));
    }

    #[Test]
    #[DataProvider('adapters')]
    public function aTagSurvivesEverythingElseTheSocketDoes(string $adapter): void
    {
        $this->start($adapter);
        $socket = $this->open(1);
        $socket->tag('session', self::SESSION);
        $socket->subscribe('u:7');
        $socket->presence(['id' => 'u7']);
        $socket->join('posts:p1');
        $socket->leave('posts:p1');
        $socket->unsubscribe('u:7');

        $this->hub->closeTagged('session', self::SESSION);
        $this->relay();

        self::assertSame([1], array_column($this->closed(), 'fd'));
        self::assertSame([], $this->hub->adapter()->roomsOf(1));
    }

    #[Test]
    #[DataProvider('adapters')]
    public function aNewSocketOnTheSameNumberDoesNotInheritTheTag(string $adapter): void
    {
        $this->start($adapter);
        $this->open(1)->tag('session', self::SESSION);
        $this->hub->handleClose(1);
        $this->open(1);

        $this->hub->closeTagged('session', self::SESSION);
        $this->relay();

        self::assertSame([], $this->closed());
    }

    #[Test]
    #[DataProvider('adapters')]
    public function everySocketOfABusyTagIsClosed(string $adapter): void
    {
        $this->start($adapter, 4096);

        for ($fd = 1; $fd <= 500; $fd++) {
            $this->open($fd)->tag('guest', 'posts:p1');
        }

        $this->hub->closeTagged('guest', 'posts:p1');
        $this->relay();

        self::assertCount(500, $this->closed());
    }

    #[Test]
    public function theValueNeverReachesRedis(): void
    {
        $this->start('redis');
        $socket = $this->open(1);
        $socket->tag('session', self::SESSION);
        $socket->subscribe('u:7');

        $this->hub->closeTagged('session', self::SESSION);

        self::assertStringNotContainsString(self::SESSION, serialize([
            $this->redis->hashes,
            $this->redis->sets,
            $this->redis->strings,
            $this->redis->published,
        ]));
    }

    #[Test]
    public function whatASocketShowsNeverNamesARedisKey(): void
    {
        $this->start('redis');
        $socket = $this->open(1);
        $socket->presence(['id' => self::SESSION]);
        $socket->subscribe('u:7');

        $keys = implode(' ', [...array_keys($this->redis->hashes), ...array_keys($this->redis->sets), ...array_keys($this->redis->strings)]);

        self::assertStringNotContainsString(self::SESSION, $keys);
    }

    #[Test]
    public function eachNodeClosesItsOwnSocketsOnly(): void
    {
        $this->start('redis');
        $otherSender = new FakeSender();
        $other = new Hub(new RedisAdapter(fn(): FakeRedis => $this->redis, $otherSender, 'nodeB'), $otherSender);
        $this->open(1)->tag('session', self::SESSION);
        $other->handleOpen(1, self::createStub(ServerRequestInterface::class));
        $other->handleOpen(9, self::createStub(ServerRequestInterface::class));
        $other->socket(9)?->tag('session', self::SESSION);

        $other->closeTagged('session', self::SESSION, 4401, 'signed out');

        self::assertSame([], $otherSender->disconnected, 'closing only publishes; each node acts when it hears it');

        $last = array_last($this->redis->published());
        self::assertNotNull($last);
        $envelope = $last['message'];
        $this->adapter()->deliver($envelope);
        $otherAdapter = $other->adapter();
        self::assertInstanceOf(RedisAdapter::class, $otherAdapter);
        $otherAdapter->deliver($envelope);

        self::assertSame([['fd' => 1, 'code' => 4401, 'reason' => 'signed out']], $this->sender->disconnected);
        self::assertSame([['fd' => 9, 'code' => 4401, 'reason' => 'signed out']], $otherSender->disconnected);
    }

    #[Test]
    public function theTableRefusesATagItHasNoRoomForRatherThanLoseOne(): void
    {
        $this->sender = new FakeSender();
        $this->hub = new Hub(new TableAdapter($this->sender, 64, 64, maxDepartures: 64, tagsBytes: 150), $this->sender);
        $socket = $this->open(1);
        $socket->tag('session', 'one');
        $socket->tag('session', 'two');

        try {
            $socket->tag('session', 'three');
            self::fail('A tag that does not fit was accepted.');
        } catch (InvalidTagException) {
            $this->hub->closeTagged('session', 'two');

            self::assertSame([1], array_column($this->closed(), 'fd'));
        }
    }

    #[Test]
    #[DataProvider('adapters')]
    public function aConnectionTheAdapterDoesNotHoldCannotBeTagged(string $adapter): void
    {
        $this->start($adapter);
        $this->open(1);

        try {
            $this->hub->adapter()->tag(2, Tag::of('session', self::SESSION));
            self::fail('A connection nobody holds was tagged.');
        } catch (InvalidTagException) {
            self::assertSame([], $this->hub->adapter()->tagged(Tag::of('session', self::SESSION)));
        }
    }

    #[Test]
    #[DataProvider('adapters')]
    public function aSocketThatClosedCannotBeTaggedAfterwards(string $adapter): void
    {
        $this->start($adapter);
        $socket = $this->open(1);
        $this->hub->handleClose(1);

        $this->expectException(InvalidTagException::class);

        $socket->tag('session', self::SESSION);
    }

    #[Test]
    public function aTagIsAHashOfItsKindAndValue(): void
    {
        self::assertSame(hash('sha256', 'session|' . self::SESSION), Tag::of('session', self::SESSION));
        self::assertNotSame(Tag::of('session', 'a'), Tag::of('guest', 'a'));
    }

    #[Test]
    #[DataProvider('unsafe')]
    public function aKindThatCouldSpellAnotherTagIsRefused(string $kind, string $value): void
    {
        $this->expectException(InvalidTagException::class);

        Tag::of($kind, $value);
    }

    /**
     * @return array<string, array{string, string}>
     */
    public static function unsafe(): array
    {
        return [
            'a separator in the kind' => ['a|b', 'c'],
            'an empty kind' => ['', 'c'],
            'an empty value' => ['session', ''],
            'whitespace in the kind' => ['a b', 'c'],
        ];
    }

    private function start(string $adapter, int $sockets = 64): void
    {
        $this->hub = new Hub(
            $adapter === 'table'
                ? new TableAdapter($this->sender, $sockets, 64, maxDepartures: 64)
                : new RedisAdapter(fn(): FakeRedis => $this->redis, $this->sender, 'nodeA'),
            $this->sender,
        );
    }

    private function adapter(): RedisAdapter
    {
        $adapter = $this->hub->adapter();
        self::assertInstanceOf(RedisAdapter::class, $adapter);

        return $adapter;
    }

    private function relay(): void
    {
        $adapter = $this->hub->adapter();

        if ($adapter instanceof RedisAdapter && $this->redis->published !== []) {
            $adapter->deliver($this->redis->published[array_key_last($this->redis->published)]['message']);
        }
    }

    /**
     * @return list<array{fd: int, code: int, reason: string}>
     */
    private function closed(): array
    {
        $closed = $this->sender->disconnected;
        usort($closed, static fn(array $a, array $b): int => $a['fd'] <=> $b['fd']);

        return $closed;
    }

    private function open(int $fd): Socket
    {
        $this->hub->handleOpen($fd, self::createStub(ServerRequestInterface::class));
        $socket = $this->hub->socket($fd);
        self::assertNotNull($socket);

        return $socket;
    }
}
