<?php

declare(strict_types=1);

/**
 * The container gave the package's wiring something other than what it asked for.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Exception;

final class WiringException extends RealtimeException
{
    public static function notA(string $id, mixed $given): self
    {
        return new self("The realtime wiring asked the container for '{$id}' and was given " . get_debug_type($given) . '.');
    }
}
