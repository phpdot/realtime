<?php

declare(strict_types=1);

/**
 * The prefix of everything this application keeps and publishes for its sockets, how often
 * each worker pings them, how long one may stay silent, and how often it asks whether their
 * identities still stand; which adapter keeps rooms and presence, and how a cluster of nodes is kept.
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
     * The adapters a project chooses by name.
     */
    public const array ADAPTERS = ['table', 'redis'];

    /**
     * @param string $prefix Prefix of the keys and the channel; two applications on one store must differ
     * @param int $heartbeatSeconds Seconds between two rounds of pings
     * @param int $silentAfterSeconds Seconds without a frame after which a socket is closed
     * @param int $standingSeconds Seconds between two checks of whether the sockets' identities still stand
     * @param string $adapter Where rooms and presence live: table (one server's workers, nothing outside) or redis (every node)
     * @param string|null $connection The Redis connection the redis adapter uses; null for Redis's default
     * @param int $clusterHeartbeatMs Milliseconds between two liveness beats of this node (redis adapter)
     * @param int $clusterLivenessSeconds Seconds a node's liveness lasts before it counts as dead
     * @param int $clusterReapMs Milliseconds between two scans for dead nodes
     * @param int $clusterReapLockSeconds Seconds one node holds the lock on reaping a dead node
     */
    public function __construct(
        public string $prefix = 'rt',
        public int $heartbeatSeconds = 15,
        public int $silentAfterSeconds = 30,
        public int $standingSeconds = 30,
        public string $adapter = 'table',
        public string|null $connection = null,
        public int $clusterHeartbeatMs = 10_000,
        public int $clusterLivenessSeconds = 30,
        public int $clusterReapMs = 15_000,
        public int $clusterReapLockSeconds = 30,
    ) {
        if (!in_array($adapter, self::ADAPTERS, true)) {
            throw InvalidConfigurationException::forField('adapter', 'it must be one of ' . implode(', ', self::ADAPTERS) . ", \"{$adapter}\" given");
        }

        if ($clusterHeartbeatMs < 1 || $clusterReapMs < 1 || $clusterReapLockSeconds < 1) {
            throw InvalidConfigurationException::forField('clusterHeartbeatMs, clusterReapMs, clusterReapLockSeconds', 'each must be at least 1');
        }

        if ($clusterLivenessSeconds * 1000 <= $clusterHeartbeatMs) {
            throw InvalidConfigurationException::forField('clusterLivenessSeconds', 'it must be longer than clusterHeartbeatMs, or every node is dead between two beats');
        }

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
