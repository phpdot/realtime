<?php

declare(strict_types=1);

/**
 * A closed socket's departure waits: if its person comes back to the room in time, on any worker or node, the room is
 * told neither leaving nor joining; if not, it is told left once the wait is over.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit;

use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Adapter\TableAdapter;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\Socket;
use PHPdot\Realtime\Tests\Support\FakeRedis;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPdot\Realtime\Wire;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\ServerRequestInterface;

final class PresenceDepartureTest extends TestCase
{
    private const string ROOM = 'posts:p1';

    private FakeSender $sender;

    private FakeRedis $redis;

    /**
     * @var list<Hub>
     */
    private array $hubs = [];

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
        return ['two workers of one node' => ['table'], 'two nodes' => ['redis']];
    }

    #[Test]
    #[DataProvider('adapters')]
    public function aReloadIsToldNeitherLeavingNorJoining(string $adapter): void
    {
        [$a, $b] = $this->start($adapter);
        $this->visit($a, 1, null);
        $this->visit($a, 2, 'm1');

        $a->handleClose(2);
        $this->visit($b, 3, 'm1');
        $a->settleDepartures(INF);

        self::assertSame([['presence:joined', 2]], $this->heardBy(1));
    }

    #[Test]
    #[DataProvider('adapters')]
    public function nobodyComingBackIsToldLeftOnlyOnceTheWaitIsOver(string $adapter): void
    {
        [$a] = $this->start($adapter);
        $this->visit($a, 1, null);
        $this->visit($a, 2, 'm1');

        $a->handleClose(2);

        self::assertSame(0, $a->settleDepartures(), 'still waiting');
        self::assertSame([['presence:joined', 2]], $this->heardBy(1));
        self::assertSame(1, $a->settleDepartures(microtime(true) + 6));
        self::assertSame([['presence:joined', 2], ['presence:left', 2]], $this->heardBy(1));
        self::assertSame(0, $a->settleDepartures(INF), 'told once');
    }

    #[Test]
    #[DataProvider('adapters')]
    public function anotherPersonJoiningCancelsNothing(string $adapter): void
    {
        [$a, $b] = $this->start($adapter);
        $this->visit($a, 1, null);
        $this->visit($a, 2, 'm1');

        $a->handleClose(2);
        $this->visit($b, 3, 'm2');
        $a->settleDepartures(INF);

        self::assertSame([['presence:joined', 2], ['presence:joined', 3], ['presence:left', 2]], $this->heardBy(1));
    }

    #[Test]
    #[DataProvider('adapters')]
    public function oneDepartureIsTakenByOneReturnOnly(string $adapter): void
    {
        [$a, $b] = $this->start($adapter);
        $this->visit($a, 1, null);
        $this->visit($a, 2, 'm1');

        $a->handleClose(2);
        $this->visit($b, 3, 'm1');
        $this->visit($a, 4, 'm1');
        $a->settleDepartures(INF);

        self::assertSame([['presence:joined', 2], ['presence:joined', 4]], $this->heardBy(1));
    }

    #[Test]
    #[DataProvider('adapters')]
    public function aSocketThatNamesNoPersonIsToldLeftAtOnce(string $adapter): void
    {
        [$a] = $this->start($adapter);
        $this->visit($a, 1, null);
        $this->visit($a, 2, null, ['away' => false]);

        $a->handleClose(2);

        self::assertSame([['presence:joined', 2], ['presence:left', 2]], $this->heardBy(1));
    }

    #[Test]
    #[DataProvider('adapters')]
    public function leavingARoomIsToldAtOnce(string $adapter): void
    {
        [$a] = $this->start($adapter);
        $this->visit($a, 1, null);
        $socket = $this->visit($a, 2, 'm1');

        $socket->leave(self::ROOM);

        self::assertSame([['presence:joined', 2], ['presence:left', 2]], $this->heardBy(1));
    }

    #[Test]
    #[DataProvider('adapters')]
    public function noWaitTellsLeftAtOnce(string $adapter): void
    {
        [$a] = $this->start($adapter, 0);
        $this->visit($a, 1, null);
        $this->visit($a, 2, 'm1');

        $a->handleClose(2);

        self::assertSame([['presence:joined', 2], ['presence:left', 2]], $this->heardBy(1));
    }

    #[Test]
    #[DataProvider('adapters')]
    public function closingOneOfTwoTabsOfThePersonTellsNothing(string $adapter): void
    {
        [$a, $b] = $this->start($adapter);
        $this->visit($a, 1, null);
        $this->visit($a, 2, 'm1');
        $this->visit($b, 3, 'm1');

        $a->handleClose(2);
        $a->settleDepartures(INF);

        self::assertSame([['presence:joined', 2], ['presence:joined', 3]], $this->heardBy(1));
    }

    #[Test]
    public function aDepartureATableCannotKeepIsToldAtOnce(): void
    {
        $adapter = new TableAdapter($this->sender, maxDepartures: 1);
        $hub = new Hub($adapter, $this->sender, new Wire(), 5, 'member');
        $this->hubs[] = $hub;

        for ($i = 0; $adapter->depart('elsewhere', 'p' . $i, $i, 60); $i++) {
            self::assertLessThan(10000, $i);
        }

        $this->visit($hub, 1, null);
        $this->visit($hub, 2, 'm1');
        $hub->handleClose(2);

        self::assertSame([['presence:joined', 2], ['presence:left', 2]], $this->heardBy(1));
    }

    #[Test]
    public function aRedisDepartureLeftByADeadNodeIsNeverTakenForAReturn(): void
    {
        $adapter = new RedisAdapter(fn(): FakeRedis => $this->redis, $this->sender, 'nodeA');
        $adapter->depart(self::ROOM, 'person', 9, -120);

        self::assertFalse($adapter->returned(self::ROOM, 'person'));
    }

    #[Test]
    public function aDepartureLeftByADeadWorkerIsNeverTakenForAReturn(): void
    {
        $adapter = new TableAdapter($this->sender);
        $adapter->depart(self::ROOM, 'person', 9, -120);

        self::assertFalse($adapter->returned(self::ROOM, 'person'));
        self::assertFalse($adapter->departed(self::ROOM, 'person', 9), 'and it is gone');
    }

    #[Test]
    public function aRedisDepartureIsTakenOnce(): void
    {
        $adapter = new RedisAdapter(fn(): FakeRedis => $this->redis, $this->sender, 'nodeA');

        $adapter->depart(self::ROOM, 'person', 9, 5);

        self::assertTrue($adapter->returned(self::ROOM, 'person'));
        self::assertFalse($adapter->returned(self::ROOM, 'person'), 'taken once');
    }

    /**
     * Two hubs over one store: two workers sharing a table, or two nodes sharing Redis.
     *
     * @return array{Hub, Hub}
     */
    private function start(string $adapter, int $leaveSeconds = 5): array
    {
        $table = new TableAdapter($this->sender);

        foreach (['nodeA', 'nodeB'] as $node) {
            $this->hubs[] = new Hub(
                $adapter === 'table' ? $table : new RedisAdapter(fn(): FakeRedis => $this->redis, $this->sender, $node),
                $this->sender,
                new Wire(),
                $leaveSeconds,
                'member',
            );
        }

        return [$this->hubs[0], $this->hubs[1]];
    }

    /**
     * @param array<string, mixed> $shown
     */
    private function visit(Hub $hub, int $fd, null|string $member, array $shown = []): Socket
    {
        $hub->handleOpen($fd, self::createStub(ServerRequestInterface::class));
        $socket = $hub->socket($fd);
        self::assertNotNull($socket);

        if ($member !== null || $shown !== []) {
            $socket->presence($member === null ? $shown : ['member' => $member, ...$shown]);
        }

        $socket->join(self::ROOM);
        $this->relay();

        return $socket;
    }

    private function relay(): void
    {
        $published = $this->redis->published;
        $this->redis->published = [];

        foreach ($published as $message) {
            foreach ($this->hubs as $hub) {
                $adapter = $hub->adapter();

                if ($adapter instanceof RedisAdapter) {
                    $adapter->deliver($message['message']);
                }
            }
        }
    }

    /**
     * What the observer heard about the others: the event and whose socket.
     *
     * @return list<array{string, mixed}>
     */
    private function heardBy(int $fd): array
    {
        $this->relay();
        $heard = [];

        foreach ($this->sender->eventsTo($fd) as $event) {
            if ($event['event'] === 'presence:here') {
                continue;
            }

            $data = $event['data'];
            $heard[] = [$event['event'], is_array($data) ? ($data['fd'] ?? null) : null];
        }

        return $heard;
    }
}
