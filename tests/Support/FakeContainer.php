<?php

declare(strict_types=1);

/**
 * A container that holds exactly what a test put in it.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Support;

use Psr\Container\ContainerInterface;
use RuntimeException;

final class FakeContainer implements ContainerInterface
{
    /**
     * @param array<string, object> $services
     */
    public function __construct(private array $services = []) {}

    public function get(string $id): object
    {
        return $this->services[$id] ?? throw new RuntimeException("Nothing is bound to '{$id}'.");
    }

    public function has(string $id): bool
    {
        return isset($this->services[$id]);
    }
}
