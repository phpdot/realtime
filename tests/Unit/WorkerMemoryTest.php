<?php

declare(strict_types=1);

/**
 * What a worker holds: only while its own word comes back on the line every worker listens on, and no longer than
 * until somebody says to let go of it.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit;

use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Tests\Support\FakeRedis;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPdot\Realtime\WorkerMemory;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class WorkerMemoryTest extends TestCase
{
    private FakeRedis $redis;

    private RedisAdapter $line;

    private RedisAdapter $otherLine;

    private WorkerMemory $memory;

    private WorkerMemory $other;

    private float $now = 1000.0;

    private int $reads = 0;

    protected function setUp(): void
    {
        $this->redis = new FakeRedis();
        $this->line = new RedisAdapter(fn(): FakeRedis => $this->redis, new FakeSender(), 'nodeA');
        $this->otherLine = new RedisAdapter(fn(): FakeRedis => $this->redis, new FakeSender(), 'nodeB');
        $this->memory = new WorkerMemory($this->line, fn(): float => $this->now);
        $this->other = new WorkerMemory($this->otherLine, fn(): float => $this->now);
    }

    #[Test]
    public function nothingIsHeldUntilItsOwnWordCameBack(): void
    {
        self::assertSame([1, 2], [$this->read(), $this->read()]);
        $this->carry();

        self::assertSame(3, $this->read(), 'read once more, and held');
        self::assertSame([3, 3], [$this->read(), $this->read()]);
    }

    #[Test]
    public function whatChangedIsLetGoOfInEveryWorker(): void
    {
        $this->hold();
        $this->other->get('list', $this->next(...));
        $this->carry();
        $theirs = $this->other->get('list', $this->next(...));
        self::assertSame($theirs, $this->other->get('list', $this->next(...)));
        $this->other->get('another', static fn(): string => 'kept');

        $this->memory->forget('list');
        self::assertSame($theirs, $this->other->get('list', $this->next(...)), 'not told yet');
        $this->carry();

        self::assertGreaterThan($theirs, $this->read());
        self::assertGreaterThan($theirs, $this->other->get('list', $this->next(...)));
        self::assertSame('kept', $this->other->get('another', static fn(): string => 'read again'), 'the others stay');
    }

    /**
     * What was read before the change was heard may be what was there before it.
     */
    #[Test]
    public function oneReadWhileItChangedIsNotHeld(): void
    {
        $this->read();
        $this->carry();
        $this->memory->get('list', function (): string {
            $this->other->forget('list');
            $this->carry();

            return 'as it was';
        });

        self::assertSame('as it is', $this->memory->get('list', static fn(): string => 'as it is'));
    }

    #[Test]
    public function aLineThatBrokeHasEverythingReadAgain(): void
    {
        $held = $this->hold();
        $this->line->broken();

        self::assertSame([$held + 1, $held + 2], [$this->read(), $this->read()]);
    }

    #[Test]
    public function aWordThatNoLongerComesBackEndsTheHolding(): void
    {
        $held = $this->hold();
        $this->now += 31.0;
        self::assertSame($held, $this->read(), 'asked for again meanwhile');
        $this->now += 30.0;

        self::assertSame([$held + 1, $held + 2], [$this->read(), $this->read()], 'and it did not come');
    }

    #[Test]
    public function aWordThatKeepsComingBackKeepsIt(): void
    {
        $held = $this->hold();

        for ($n = 0; $n < 10; $n++) {
            $this->now += 31.0;
            self::assertSame($held, $this->read());
            $this->carry();
        }
    }

    #[Test]
    public function aLineThatCannotBeSpokenOnFailsNobody(): void
    {
        $dead = new WorkerMemory(new RedisAdapter(static fn(): FakeRedis => throw new RuntimeException('Redis is away.'), new FakeSender(), 'nodeA'), fn(): float => $this->now);

        self::assertSame([1, 2], [$dead->get('list', $this->next(...)), $dead->get('list', $this->next(...))]);
    }

    #[Test]
    public function whereThereIsNoLineItIsReadEachTime(): void
    {
        $alone = new WorkerMemory(null, fn(): float => $this->now);
        $alone->forget('list');

        self::assertSame([1, 2], [$alone->get('list', $this->next(...)), $alone->get('list', $this->next(...))]);
    }

    private function read(): int
    {
        return $this->memory->get('list', $this->next(...));
    }

    private function next(): int
    {
        return ++$this->reads;
    }

    private function hold(): int
    {
        $this->read();
        $this->carry();

        return $this->read();
    }

    /**
     * What was said on the line reaches both workers.
     */
    private function carry(): void
    {
        $said = $this->redis->published;
        $this->redis->published = [];

        foreach ($said as $one) {
            $this->line->deliver($one['message']);
            $this->otherLine->deliver($one['message']);
        }
    }
}
