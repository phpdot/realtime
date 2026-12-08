<?php

declare(strict_types=1);

/**
 * Presence that could not be kept.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Exception;

final class InvalidPresenceException extends RealtimeException
{
    public static function unknownConnection(int $fd): self
    {
        return new self("Socket {$fd} is not held here, so it has nothing to show.");
    }

    public static function tooLarge(int $fd, int $bytes, int $limit): self
    {
        return new self("What socket {$fd} shows takes {$bytes} bytes; the table keeps {$limit}.");
    }

    public static function notKept(int $fd): self
    {
        return new self("What socket {$fd} shows could not be written.");
    }
}
