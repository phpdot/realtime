<?php

declare(strict_types=1);

/**
 * Timers whose every fire is a bounded, cancellable coroutine.
 *
 * Socket work parked on an unanswering peer outlives every configured timeout under the
 * coroutine hooks, and a parked beat holds the worker's drain for its full window. So each beat
 * runs in its own coroutine with a watchdog, and halt() clears the timers and cancels what is
 * in flight.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Bridge;

use Closure;
use Swoole\Coroutine;
use Swoole\Timer;
use Throwable;

final class Ticker
{
    /** @var array<int, true> The armed ticks' ids */
    private array $tickIds = [];

    /** @var array<int, int> The in-flight beats' coroutines, each with its watchdog timer */
    private array $beats = [];

    /**
     * @param int $beatLimitMs Wall-clock bound on one beat
     */
    public function __construct(private readonly int $beatLimitMs = 5000) {}

    /**
     * Runs a beat at an interval until halt().
     *
     * @param int $intervalMs Cadence
     * @param Closure(): mixed $beat The work of one beat; what it throws ends that beat only
     *
     * @return void
     */
    public function every(int $intervalMs, Closure $beat): void
    {
        $tickId = Timer::tick($intervalMs, function () use ($beat): void {
            $this->once($beat);
        });

        if ($tickId !== false) {
            $this->tickIds[$tickId] = true;
        }
    }

    /**
     * Runs one beat now, bounded and cancelled as those of an interval are.
     *
     * @param Closure(): mixed $beat The work of the beat; what it throws ends it only
     *
     * @return void
     */
    public function once(Closure $beat): void
    {
        $cid = Coroutine::create(function () use ($beat): void {
            try {
                $beat();
            } catch (Throwable) {
            } finally {
                $this->finished(Coroutine::getCid());
            }
        });

        if ($cid === false || !Coroutine::exists($cid)) {
            return;
        }

        $watchdog = Timer::after($this->beatLimitMs, function () use ($cid): void {
            unset($this->beats[$cid]);

            if (Coroutine::exists($cid)) {
                Coroutine::cancel($cid);
            }
        });

        if ($watchdog !== false) {
            $this->beats[$cid] = $watchdog;
        }
    }

    /**
     * Clears the timers and cancels the beats in flight — the worker-exit call.
     *
     * @return void
     */
    public function halt(): void
    {
        foreach (array_keys($this->tickIds) as $id) {
            Timer::clear($id);
        }

        $this->tickIds = [];

        foreach ($this->beats as $cid => $watchdog) {
            Timer::clear($watchdog);

            if (Coroutine::exists($cid)) {
                Coroutine::cancel($cid);
            }
        }

        $this->beats = [];
    }

    /**
     * Drops the watchdog of a beat that ended on its own.
     *
     * @param int $cid
     *
     * @return void
     */
    private function finished(int $cid): void
    {
        if (isset($this->beats[$cid])) {
            Timer::clear($this->beats[$cid]);
            unset($this->beats[$cid]);
        }
    }
}
