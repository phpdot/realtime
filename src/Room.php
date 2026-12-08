<?php

declare(strict_types=1);

/**
 * Builds room names from parts, so a value put into a name can never spell another room.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime;

use PHPdot\Realtime\Exception\InvalidRoomException;

final class Room
{
    /**
     * The parts joined by colons: Room::of('u', $userId) is "u:{id}".
     *
     * @param int|string ...$parts Each non-empty, with no colon and no whitespace
     *
     * @throws InvalidRoomException
     *
     * @return string
     */
    public static function of(int|string ...$parts): string
    {
        if ($parts === []) {
            throw InvalidRoomException::noParts();
        }

        $position = 0;

        foreach ($parts as $part) {
            $position++;

            if (preg_match('/^[^:\s]+$/D', (string) $part) !== 1) {
                throw InvalidRoomException::part($position);
            }
        }

        return implode(':', $parts);
    }
}
