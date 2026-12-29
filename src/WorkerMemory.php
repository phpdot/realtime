<?php

declare(strict_types=1);

/**
 * What this worker holds, let go of through the line every worker listens on (the relay of the Redis adapter).
 *
 * A message nobody hears is lost, so a worker holds a thing only while it knows that it hears: it says something to
 * itself on that line and waits for it to come back, again every half a minute. While its own word has not come back,
 * or came back too long ago, everything is read each time; a line that broke has everything let go of. A process with
 * no such line (a command, a server on the table adapter) therefore never holds anything.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime;

use Closure;
use PHPdot\Contracts\Server\WorkerMemoryInterface;
use PHPdot\Realtime\Adapter\RedisAdapter;
use Throwable;

final class WorkerMemory implements WorkerMemoryInterface
{
    private const float ASKED_EVERY = 30.0;

    private const float SURE_FOR = 60.0;

    /**
     * @var array<string, mixed>
     */
    private array $held = [];

    /**
     * How often each was let go of: one read before that is not held after it.
     *
     * @var array<string, int>
     */
    private array $forgotten = [];

    private int $breaks = 0;

    private float $askedAt = 0.0;

    private float $heardAt = 0.0;

    /**
     * What this process calls itself on the line, and which process that was: workers are copies of one that forked.
     */
    private string $me = '';

    private int $process = 0;

    /**
     * @param RedisAdapter|null $line The line every worker listens on; null where there is none
     * @param Closure(): float $clock Seconds that only go forward
     */
    public function __construct(
        private readonly RedisAdapter|null $line,
        private readonly Closure $clock,
    ) {
        $line?->onTold($this->told(...), $this->broken(...));
    }

    public function get(string $name, Closure $read): mixed
    {
        if (array_key_exists($name, $this->held) && $this->hears()) {
            return $this->held[$name];
        }

        $this->ask();
        $before = [$this->forgotten[$name] ?? 0, $this->breaks];
        $value = $read();

        if ($this->hears() && $before === [$this->forgotten[$name] ?? 0, $this->breaks]) {
            $this->held[$name] = $value;
        }

        return $value;
    }

    public function forget(string $name): void
    {
        $this->letGo($name);
        $this->line?->tell('forget', $name);
    }

    /**
     * Whether what is said on the line reaches this worker: its own word came back, and not too long ago.
     */
    private function hears(): bool
    {
        $now = ($this->clock)();

        if ($this->heardAt === 0.0 || $this->process !== getmypid()) {
            return false;
        }

        if ($now - $this->heardAt >= self::SURE_FOR) {
            $this->broken();

            return false;
        }

        if ($now - $this->heardAt >= self::ASKED_EVERY) {
            $this->ask();
        }

        return true;
    }

    private function ask(): void
    {
        $now = ($this->clock)();

        if ($this->process !== getmypid()) {
            $this->process = (int) getmypid();
            $this->me = bin2hex(random_bytes(8));
            $this->broken();
            $this->askedAt = 0.0;
        }

        if ($this->line === null || ($this->askedAt !== 0.0 && $now - $this->askedAt < 1.0) || ($this->heardAt !== 0.0 && $now - $this->heardAt < self::ASKED_EVERY)) {
            return;
        }

        $this->askedAt = $now;

        /**
         * One that cannot be said is one that does not come back: nothing is held, and whoever asked has their answer.
         */
        try {
            $this->line->tell('hear', $this->me);
        } catch (Throwable) {
        }
    }

    private function told(string $what, string $name): void
    {
        if ($what === 'forget') {
            $this->letGo($name);
        } elseif ($what === 'hear' && $name === $this->me && $this->process === getmypid()) {
            $this->heardAt = ($this->clock)();
        }
    }

    private function letGo(string $name): void
    {
        $this->forgotten[$name] = ($this->forgotten[$name] ?? 0) + 1;
        unset($this->held[$name]);
    }

    /**
     * Something may have been said that this worker did not hear.
     */
    private function broken(): void
    {
        $this->held = [];
        $this->heardAt = 0.0;
        $this->breaks++;
    }
}
