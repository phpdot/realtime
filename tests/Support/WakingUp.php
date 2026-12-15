<?php

declare(strict_types=1);

/**
 * A class that counts every time PHP rebuilds one of it from a serialized form.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Support;

final class WakingUp
{
    public static int $woken = 0;

    public string $name = 'woken';

    public function __wakeup(): void
    {
        self::$woken++;
    }
}
