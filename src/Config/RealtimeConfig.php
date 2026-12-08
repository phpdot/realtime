<?php

declare(strict_types=1);

/**
 * The prefix of everything this application keeps and publishes for its sockets, how often
 * each worker pings them, how long one may stay silent, and how often it asks whether their
 * identities still stand.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Config;

use PHPdot\Container\Attribute\Config;
use PHPdot\Realtime\Exception\InvalidConfigurationException;

#[Config('realtime')]
final readonly class RealtimeConfig
{
    /**
     * @param string $prefix Prefix of the keys and the channel; two applications on one store must differ
     * @param int $heartbeatSeconds Seconds between two rounds of pings
     * @param int $silentAfterSeconds Seconds without a frame after which a socket is closed
     * @param int $standingSeconds Seconds between two checks of whether the sockets' identities still stand
     */
    public function __construct(
        public string $prefix = 'rt',
        public int $heartbeatSeconds = 15,
        public int $silentAfterSeconds = 30,
        public int $standingSeconds = 30,
    ) {
        if (preg_match('/^[A-Za-z0-9_.:-]+$/D', $prefix) !== 1) {
            throw InvalidConfigurationException::forField('prefix', 'it must be letters, digits, ".", "_", ":" or "-"');
        }

        if ($heartbeatSeconds < 1) {
            throw InvalidConfigurationException::forField('heartbeatSeconds', 'it must be at least 1');
        }

        if ($silentAfterSeconds <= $heartbeatSeconds) {
            throw InvalidConfigurationException::forField('silentAfterSeconds', 'it must be longer than heartbeatSeconds, or every socket is closed before it is pinged twice');
        }

        if ($standingSeconds < 1) {
            throw InvalidConfigurationException::forField('standingSeconds', 'it must be at least 1');
        }
    }
}
