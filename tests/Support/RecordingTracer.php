<?php

declare(strict_types=1);

/**
 * A tracer that keeps what was logged, by channel.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Support;

use PHPdot\Contracts\Logs\PendingLogInterface;
use PHPdot\Contracts\Logs\SpanContextInterface;
use PHPdot\Contracts\Logs\SpanInterface;
use PHPdot\Contracts\Logs\TracerInterface;
use RuntimeException;

final class RecordingTracer implements TracerInterface
{
    /**
     * @var list<array{channel: string, level: string, message: string, context: array<string, mixed>}>
     */
    public array $logs = [];

    private string $channel = 'app';

    public function channel(string $name): self
    {
        $this->channel = $name;

        return $this;
    }

    public function span(string $name, string $kind = 'internal'): SpanInterface
    {
        throw new RuntimeException('not needed here');
    }

    public function current(): SpanInterface
    {
        throw new RuntimeException('not needed here');
    }

    public function context(): SpanContextInterface
    {
        throw new RuntimeException('not needed here');
    }

    public function trace(string $name, string $kind, callable $callback): mixed
    {
        throw new RuntimeException('not needed here');
    }

    public function debug(string $message, array $context = []): PendingLogInterface
    {
        return $this->log('debug', $message, $context);
    }

    public function info(string $message, array $context = []): PendingLogInterface
    {
        return $this->log('info', $message, $context);
    }

    public function notice(string $message, array $context = []): PendingLogInterface
    {
        return $this->log('notice', $message, $context);
    }

    public function warning(string $message, array $context = []): PendingLogInterface
    {
        return $this->log('warning', $message, $context);
    }

    public function error(string $message, array $context = []): PendingLogInterface
    {
        return $this->log('error', $message, $context);
    }

    public function critical(string $message, array $context = []): PendingLogInterface
    {
        return $this->log('critical', $message, $context);
    }

    public function alert(string $message, array $context = []): PendingLogInterface
    {
        return $this->log('alert', $message, $context);
    }

    public function emergency(string $message, array $context = []): PendingLogInterface
    {
        return $this->log('emergency', $message, $context);
    }

    /**
     * @param array<string, mixed> $context
     */
    private function log(string $level, string $message, array $context): PendingLogInterface
    {
        $this->logs[] = ['channel' => $this->channel, 'level' => $level, 'message' => $message, 'context' => $context];

        return new class implements PendingLogInterface {
            public function secure(): static
            {
                return $this;
            }
        };
    }
}
