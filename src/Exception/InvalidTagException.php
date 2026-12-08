<?php

declare(strict_types=1);

/**
 * A tag that could not be built or kept safely.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Exception;

final class InvalidTagException extends RealtimeException
{
    public static function kind(): self
    {
        return new self('The kind of a tag is empty or holds a "|" or whitespace; it could spell another tag.');
    }

    public static function emptyValue(string $kind): self
    {
        return new self("A '{$kind}' tag needs a value.");
    }

    public static function unknownConnection(int $fd): self
    {
        return new self("Socket {$fd} is not held here, so it cannot be tagged: it would stay open with nothing able to close it.");
    }

    public static function notKept(int $fd): self
    {
        return new self("The tag of socket {$fd} could not be written.");
    }

    public static function noRoom(int $fd): self
    {
        return new self("Socket {$fd} carries as many tags as the table has room for; one more would lose them all.");
    }
}
