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
use PHPdot\Realtime\Tests\Support\BetweenReads;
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

    /**
     * Two pages reloading at once: each comes in while the other is on its way back, and is told of nobody's return, so
     * the list it is given must already name them.
     */
    #[Test]
    #[DataProvider('adapters')]
    public function whoeverIsStillWaitedForIsHere(string $adapter): void
    {
        [$a, $b] = $this->start($adapter);
        $this->visit($a, 1, 'm1', ['away' => true]);
        $this->visit($b, 2, 'm2');

        $a->handleClose(1);
        $b->handleClose(2);
        $this->visit($b, 3, 'm2');
        self::assertSame([['member' => 'm1', 'away' => true]], $this->hereFor(3), 'as they were shown');

        $this->visit($a, 4, 'm1');
        self::assertSame([['member' => 'm2']], $this->hereFor(4), 'and themselves nobody is told of');
        $a->settleDepartures(INF);
        $b->settleDepartures(INF);
        self::assertSame([], $this->heardBy(3), 'the first is back, and was never gone');
    }

    #[Test]
    #[DataProvider('adapters')]
    public function whoeverIsNotWaitedForAnyMoreIsNotHere(string $adapter): void
    {
        [$a, $b] = $this->start($adapter);
        $this->visit($a, 1, 'm1');
        $this->visit($a, 2, 'm3');
        $a->handleClose(1);
        $a->handleClose(2);
        $a->settleDepartures(INF);
        $this->visit($b, 3, 'm2');
        self::assertSame([], $this->hereFor(3));

        $b->adapter()->depart(self::ROOM, 'left behind by a dead worker', 9, ['member' => 'm4'], -4);
        $this->visit($a, 4, 'm5');
        self::assertSame([['member' => 'm2']], $this->hereFor(4));
    }

    /**
     * Until the room is told, a return is taken without a word, so the wait lasts as long for whoever comes in.
     */
    #[Test]
    #[DataProvider('adapters')]
    public function oneWhoseTimeIsOverButIsNotToldYetIsHere(string $adapter): void
    {
        [$a, $b] = $this->start($adapter);
        $a->adapter()->depart(self::ROOM, hash('sha256', "member\0m1"), 9, ['member' => 'm1'], -1);
        $this->visit($b, 3, 'm2');
        self::assertSame([['member' => 'm1']], $this->hereFor(3));

        $this->visit($a, 4, 'm1');
        self::assertSame([], $this->heardBy(3), 'and came back unheard');
    }

    /**
     * The room is told while the one coming in is still reading who is there: the leaving reaches them first, and the
     * list after it must not name the one who left.
     */
    #[Test]
    #[DataProvider('adapters')]
    public function oneWhoIsToldGoneWhileTheListIsReadIsNotInIt(string $adapter): void
    {
        [$a, $b] = $this->start($adapter);
        $this->visit($a, 1, 'm1');
        $a->handleClose(1);

        $between = new BetweenReads($b->adapter(), static fn(): int => $a->settleDepartures(INF));
        $newcomer = new Hub($between, $this->sender, new Wire(), 5, 'member');
        $this->hubs[] = $newcomer;
        $this->visit($newcomer, 3, 'm2');

        self::assertTrue($between->isDone);
        self::assertSame([], $this->hereFor(3));
    }

    #[Test]
    #[DataProvider('adapters')]
    public function oneWhoComesBackWhileTheListIsReadIsInIt(string $adapter): void
    {
        [$a, $b] = $this->start($adapter);
        $this->visit($a, 1, 'm1');
        $a->handleClose(1);

        $between = new BetweenReads($b->adapter(), fn(): Socket => $this->visit($a, 2, 'm1', ['page' => 'new']));
        $newcomer = new Hub($between, $this->sender, new Wire(), 5, 'member');
        $this->hubs[] = $newcomer;
        $this->visit($newcomer, 3, 'm2');

        self::assertTrue($between->isDone);
        self::assertSame([['member' => 'm1', 'page' => 'new']], $this->hereFor(3));
    }

    /**
     * A node that dies while departures wait tells them to nobody, and whoever came in meanwhile was told they are here.
     */
    #[Test]
    public function whatADeadNodeLeftWaitingIsToldByAnother(): void
    {
        [, $b] = $this->start('redis');
        $this->visit($b, 3, 'm2');
        $this->visit($b, 4, 'm4');
        $dead = $this->node('dead');

        foreach (['m1', 'm4'] as $number => $member) {
            $dead->depart(self::ROOM, hash('sha256', "member\0{$member}"), $number, ['member' => $member], -4);
        }

        $dead->depart(self::ROOM, hash('sha256', "member\0m5"), 5, ['member' => 'm5'], 5);
        $this->node('live')->reap();
        self::assertSame(['m1'], $this->leftBy(3), 'one is here on another page, one is still waited for');

        $this->node('live')->reap();
        self::assertSame(['m1'], $this->leftBy(3), 'told once');
        self::assertCount(1, $this->redis->hashes['rt:leaving:' . self::ROOM] ?? [], 'and nothing of it is kept');
    }

    /**
     * Everyone of a node that is killed comes back to another long before it counts as dead: they never left.
     */
    #[Test]
    public function whoeverIsBackOnAnotherNodeIsNotToldGoneWithTheirDeadOne(): void
    {
        [, $b] = $this->start('redis');
        $this->visit($b, 3, 'm2');
        $this->visit($b, 4, 'm1');
        $dead = $this->node('dead');
        $dead->heartbeatNode(30);

        foreach (['m1', 'm5', 'm5'] as $fd => $member) {
            $dead->add($fd, [self::ROOM], true);
            $dead->show($fd, ['member' => $member]);
        }

        unset($this->redis->strings['rt:node:dead']);
        self::assertSame(3, $this->node('live')->reap());
        self::assertSame(['m5'], $this->leftBy(3), 'once for two pages');
    }

    /**
     * Each node numbers its own sockets, so two of them may have the same number: neither is taken for the other.
     */
    #[Test]
    public function aSocketOfAnotherNodeWithTheSameNumberIsHere(): void
    {
        [$a, $b] = $this->start('redis');
        $this->visit($a, 7, 'm1');
        $this->visit($b, 7, 'm2');
        self::assertSame([['member' => 'm1']], $this->hereFor(7));

        $this->visit($b, 8, 'm1');
        self::assertEqualsCanonicalizing([['member' => 'm1'], ['member' => 'm2']], $this->hereFor(8), 'another page of one person names them as before');
    }

    /**
     * One person is named once, by the page that is open, and one who waits in another room is not here.
     */
    #[Test]
    #[DataProvider('adapters')]
    public function onePersonIsHereOnce(string $adapter): void
    {
        [$a, $b] = $this->start($adapter);
        $this->visit($a, 1, 'm1', ['page' => 'old']);
        $this->visit($a, 2, 'm1', ['page' => 'open']);
        $a->handleClose(1);
        $b->adapter()->depart('another room', 'm6', 8, ['member' => 'm6'], 5);
        $this->visit($b, 3, 'm2');

        self::assertSame([['member' => 'm1', 'page' => 'open']], $this->hereFor(3));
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
        $adapter = new TableAdapter($this->sender, 64, 64, maxDepartures: 1);
        $hub = new Hub($adapter, $this->sender, new Wire(), 5, 'member');
        $this->hubs[] = $hub;

        for ($i = 0; $adapter->depart('elsewhere', 'p' . $i, $i, null, 60); $i++) {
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
        $adapter->depart(self::ROOM, 'person', 9, null, -120);

        self::assertFalse($adapter->returned(self::ROOM, 'person'));
    }

    #[Test]
    public function aDepartureLeftByADeadWorkerIsNeverTakenForAReturn(): void
    {
        $adapter = new TableAdapter($this->sender, 64, 64, maxDepartures: 64);
        $adapter->depart(self::ROOM, 'person', 9, null, -120);

        self::assertFalse($adapter->returned(self::ROOM, 'person'));
        self::assertFalse($adapter->departed(self::ROOM, 'person', 9), 'and it is gone');
    }

    #[Test]
    public function aRedisDepartureIsTakenOnce(): void
    {
        $adapter = new RedisAdapter(fn(): FakeRedis => $this->redis, $this->sender, 'nodeA');

        $adapter->depart(self::ROOM, 'person', 9, null, 5);

        self::assertTrue($adapter->returned(self::ROOM, 'person'));
        self::assertFalse($adapter->returned(self::ROOM, 'person'), 'taken once');
    }

    #[Test]
    #[DataProvider('adapters')]
    public function whoAppearsIsSeenAndIsNotHandedEverybody(string $adapter): void
    {
        [$a, $b] = $this->start($adapter);
        $this->visit($a, 1, 'm1');
        $b->handleOpen(2, self::createStub(ServerRequestInterface::class));
        $socket = $b->socket(2);
        self::assertNotNull($socket);
        $socket->presence(['member' => 'm2']);
        $socket->appear(self::ROOM);

        self::assertSame([['presence:joined', 2]], $this->heardBy(1));
        self::assertNotContains('presence:here', array_column($this->sender->eventsTo(2), 'event'));

        $b->handleClose(2);
        $b->settleDepartures(INF);
        self::assertSame(['m2'], $this->leftBy(1), 'and leaves as anybody');
    }

    #[Test]
    #[DataProvider('adapters')]
    public function onesOwnRoomOrTheWaitSaysWhoIsHere(string $adapter): void
    {
        [$a, $b] = $this->start($adapter);
        $people = ['m1' => 'member.m1', 'm2' => 'member.m2', 'm3' => 'member.m3'];
        $this->visit($a, 1, 'm1')->subscribe('member.m1');
        $this->visit($b, 2, 'm2')->subscribe('member.m2');

        $here = $a->whoIsHere($people, self::ROOM);
        self::assertSame(['m1', 'm2'], $here->people);
        self::assertSame([true, false], [$here->has('m2'), $here->has('m3')]);
        self::assertMatchesRegularExpression('/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6}Z$/', $here->at);

        $b->handleClose(2);
        self::assertSame(['m1', 'm2'], $a->whoIsHere($people, self::ROOM)->people, 'closed a moment ago, and still waited for');

        $b->settleDepartures(INF);
        self::assertSame(['m1'], $a->whoIsHere($people, self::ROOM)->people);
        self::assertSame([], $a->whoIsHere([], self::ROOM)->people);
    }

    /**
     * Two hubs over one store: two workers sharing a table, or two nodes sharing Redis.
     *
     * @return array{Hub, Hub}
     */
    private function start(string $adapter, int $leaveSeconds = 5): array
    {
        $table = new TableAdapter($this->sender, 64, 64, maxDepartures: 64);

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

    /**
     * Whom the socket was told are here as it came in, the last time.
     *
     * @return list<mixed>
     */
    private function hereFor(int $fd): array
    {
        foreach (array_reverse($this->sender->eventsTo($fd)) as $event) {
            if ($event['event'] === 'presence:here' && is_array($event['data']) && is_array($event['data']['members'] ?? null)) {
                return array_values($event['data']['members']);
            }
        }

        self::fail('nobody told it who is here');
    }

    private function node(string $id): RedisAdapter
    {
        return new RedisAdapter(fn(): FakeRedis => $this->redis, $this->sender, $id, personKey: 'member');
    }

    /**
     * Who the observer was told is gone.
     *
     * @return list<mixed>
     */
    private function leftBy(int $fd): array
    {
        $this->relay();
        $left = [];

        foreach ($this->sender->eventsTo($fd) as $event) {
            $presence = is_array($event['data']) ? ($event['data']['presence'] ?? null) : null;

            if ($event['event'] === 'presence:left' && is_array($presence)) {
                $left[] = $presence['member'] ?? null;
            }
        }

        return $left;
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
