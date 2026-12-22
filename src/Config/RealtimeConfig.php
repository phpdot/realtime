<?php

declare(strict_types=1);

/**
 * The prefix of everything this application keeps and publishes for its sockets, how often
 * each worker pings them, how long one may stay silent, and how often it asks whether their
 * identities still stand; which adapter keeps rooms and presence, how a cluster of nodes is kept, and how the frames
 * a page and the server exchange are encoded.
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
     * The encodings of the frames on the line: JSON text frames, or MessagePack binary frames.
     */
    public const array ENCODINGS = ['json', 'msgpack'];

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
     * @param string $encoding How frames travel between the page and the server: json (text frames) or msgpack (binary
     *                         frames, the same frame packed; needs the msgpack extension). The page must speak the same one.
     * @param int $presenceLeaveSeconds Seconds a socket's `presence:left` waits after it closes: a person who comes back to
     *                                  the room meanwhile (a reload) is told neither leaving nor joining. 0 tells at once
     * @param string $presencePerson The presence key whose value says who the person is (`member`); a socket that shows
     *                               none is told left at once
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
        public string $encoding = 'json',
        public int $presenceLeaveSeconds = 5,
        public string $presencePerson = 'member',
    ) {
        if (!in_array($encoding, self::ENCODINGS, true)) {
            throw InvalidConfigurationException::forField('encoding', 'it must be one of ' . implode(', ', self::ENCODINGS) . ", \"{$encoding}\" given");
        }

        if ($encoding === 'msgpack' && !function_exists('msgpack_pack')) {
            throw InvalidConfigurationException::forField('encoding', 'msgpack needs the msgpack extension; install it or choose "json"');
        }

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

        if ($presenceLeaveSeconds < 0) {
            throw InvalidConfigurationException::forField('presenceLeaveSeconds', 'it must not be negative');
        }

        if ($presencePerson === '') {
            throw InvalidConfigurationException::forField('presencePerson', 'it names the presence key that says who the person is');
        }
    }
}
