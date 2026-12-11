<?php

declare(strict_types=1);

/**
 * A process that holds no sockets can only publish; a worker reaches its own.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit\Sender;

use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\Sender\ProcessSender;
use PHPdot\Realtime\Sender\PublishOnly;
use PHPdot\Realtime\Tests\Support\FakeRedis;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

final class ProcessSenderTest extends TestCase
{
    #[Test]
    public function aProcessWithoutSocketsPushesPingsAndClosesNothing(): void
    {
        foreach ([new PublishOnly(), new ProcessSender()] as $sender) {
            self::assertFalse($sender->pushWs(1, '{}'));
            self::assertFalse($sender->pingWs(1));
            self::assertFalse($sender->disconnect(1, 4401, 'signed out'));
            self::assertFalse($sender->exists(1));
        }
    }

    #[Test]
    public function onceItReachesItsSocketsItUsesThem(): void
    {
        $sockets = new FakeSender();
        $sender = new ProcessSender();

        $sender->reach($sockets);

        self::assertTrue($sender->pushWs(1, '{"event":"hello"}'));
        self::assertTrue($sender->pingWs(2));
        self::assertTrue($sender->disconnect(3, 4401, 'signed out'));
        self::assertTrue($sender->exists(4));
        self::assertSame(['{"event":"hello"}'], $sockets->sent[1]);
        self::assertSame([2], $sockets->pinged);
        self::assertSame([['fd' => 3, 'code' => 4401, 'reason' => 'signed out']], $sockets->disconnected);
    }

    #[Test]
    public function aPublishingProcessIsNeverANodeOfTheCluster(): void
    {
        $redis = new FakeRedis();
        $hub = new Hub(new RedisAdapter(static fn(): FakeRedis => $redis, new PublishOnly(), 'drain:1', 'chat:rt'), new PublishOnly());

        $hub->to('u:7')->emit('row.changed', ['id' => 'p1']);
        $hub->everyone()->emit('maintenance');
        $hub->closeTagged('session', 's1', 4401, 'signed out');
        $hub->evict('posts:p1');

        self::assertCount(4, $redis->published);
        self::assertSame(['chat:rt:broadcast'], array_values(array_unique(array_column($redis->published, 'channel'))));
        self::assertSame([], $redis->hashes, 'no connection, no room');
        self::assertSame([], $redis->sets, 'no node registered, no connection index');
        self::assertSame([], $redis->strings, 'no liveness key');
    }

    #[Test]
    public function whatAPublishingProcessSendsReachesAWorkersSockets(): void
    {
        $redis = new FakeRedis();
        $publisher = new Hub(new RedisAdapter(static fn(): FakeRedis => $redis, new PublishOnly(), 'drain:1'), new PublishOnly());
        $sockets = new FakeSender();
        $sender = new ProcessSender();
        $sender->reach($sockets);
        $workerAdapter = new RedisAdapter(static fn(): FakeRedis => $redis, $sender, 'node:1');
        $workerAdapter->add(5, ['u:7']);
        $redis->published = [];

        $publisher->to('u:7')->emit('row.changed', ['id' => 'p1']);
        $published = $redis->published();
        self::assertArrayHasKey(0, $published);
        $workerAdapter->deliver($published[0]['message']);

        self::assertSame(['row.changed'], $sockets->eventNamesTo(5));
    }
}
