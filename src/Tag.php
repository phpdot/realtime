<?php

declare(strict_types=1);

/**
 * What a socket is tagged with so it can be closed later, as a hash: the value itself — a
 * session id, a room — is never stored, relayed or used as a key.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime;

use PHPdot\Realtime\Exception\InvalidTagException;
use SensitiveParameter;

final class Tag
{
    /**
     * The sha256 of "kind|value".
     *
     * @param string $kind Non-empty, with no "|" and no whitespace
     * @param string $value Non-empty
     *
     * @throws InvalidTagException
     *
     * @return string
     */
    public static function of(string $kind, #[SensitiveParameter] string $value): string
    {
        if (preg_match('/^[^|\s]+$/D', $kind) !== 1) {
            throw InvalidTagException::kind();
        }

        if ($value === '') {
            throw InvalidTagException::emptyValue($kind);
        }

        return hash('sha256', $kind . '|' . $value);
    }
}
