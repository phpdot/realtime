<?php

declare(strict_types=1);

/**
 * A ticker runs each beat in its own coroutine, bounds it, and stops everything on halt.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit\Bridge;

use PHPdot\Realtime\Bridge\Ticker;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Swoole\Coroutine;

use function Swoole\Coroutine\run;

use Swoole\Timer;

final class TickerTest extends TestCase
{
    #[Test]
    public function itBeatsUntilHalted(): void
    {
        $beats = 0;
        $afterHalt = 0;

        run(static function () use (&$beats, &$afterHalt): void {
            $ticker = new Ticker();
            $ticker->every(10, static function () use (&$beats): void {
                $beats++;
            });

            Coroutine::sleep(0.065);
            $ticker->halt();
            $afterHalt = $beats;
            Coroutine::sleep(0.04);
        });

        self::assertGreaterThanOrEqual(3, $afterHalt);
        self::assertSame($afterHalt, $beats, 'nothing beats after halt');
    }

    #[Test]
    public function aBeatThatParksIsCancelledAtItsLimit(): void
    {
        $finished = false;
        $cancelled = false;

        run(static function () use (&$finished, &$cancelled): void {
            $ticker = new Ticker(beatLimitMs: 20);
            $ticker->every(10, static function () use (&$finished, &$cancelled): void {
                if (Coroutine::sleep(5) === false || Coroutine::isCanceled()) {
                    $cancelled = true;

                    return;
                }

                $finished = true;
            });

            Coroutine::sleep(0.08);
            $ticker->halt();
        });

        self::assertTrue($cancelled);
        self::assertFalse($finished);
    }

    #[Test]
    public function haltLeavesNoTimerBehindEvenWithABeatInFlight(): void
    {
        $left = -1;

        run(static function () use (&$left): void {
            $ticker = new Ticker();
            $ticker->every(10, static function (): void {
                Coroutine::sleep(5);
            });

            Coroutine::sleep(0.03);
            $ticker->halt();
            $left = iterator_count(Timer::list());
        });

        self::assertSame(0, $left, 'neither the tick nor the beat\'s watchdog is left to hold an exiting worker');
    }

    #[Test]
    public function haltCancelsABeatInFlight(): void
    {
        $finished = false;

        run(static function () use (&$finished): void {
            $ticker = new Ticker();
            $ticker->every(10, static function () use (&$finished): void {
                Coroutine::sleep(5);

                if (!Coroutine::isCanceled()) {
                    $finished = true;
                }
            });

            Coroutine::sleep(0.03);
            $ticker->halt();
        });

        self::assertFalse($finished);
    }

    #[Test]
    public function aBeatThatThrowsDoesNotStopTheNext(): void
    {
        $beats = 0;

        run(static function () use (&$beats): void {
            $ticker = new Ticker();
            $ticker->every(10, static function () use (&$beats): void {
                $beats++;

                throw new \RuntimeException('the store is away');
            });

            Coroutine::sleep(0.045);
            $ticker->halt();
        });

        self::assertGreaterThanOrEqual(2, $beats);
    }
}
