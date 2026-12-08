<?php

declare(strict_types=1);

/**
 * A broadcast that names nobody. It is refused: with no room it would have reached everyone.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Exception;

final class EmptyAudienceException extends RealtimeException
{
    public static function for(string $event): self
    {
        return new self("'{$event}' was broadcast to no room. Name the rooms, or ask for everyone() by name.");
    }
}
