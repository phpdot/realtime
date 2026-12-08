<?php

declare(strict_types=1);

/**
 * A configuration value this package cannot work with.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Exception;

final class InvalidConfigurationException extends RealtimeException
{
    public static function forField(string $field, string $why): self
    {
        return new self("realtime.{$field} is invalid: {$why}.");
    }
}
