<?php

declare(strict_types=1);

/**
 * A room name that could not be built safely.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Exception;

final class InvalidRoomException extends RealtimeException
{
    public static function noParts(): self
    {
        return new self('A room name needs at least one part.');
    }

    public static function part(int $position): self
    {
        return new self("Part {$position} of a room name is empty or holds a colon or whitespace; it could spell another room.");
    }
}
