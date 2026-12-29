<?php

declare(strict_types=1);

/**
 * The adapter config/realtime.php names, the hub over it and the cluster's maintenance: table (one server's
 * workers, built before the fork) or redis (every node, on a named Redis connection, with a dedicated subscription).
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime;

use function PHPdot\Container\singleton;

use PHPdot\Contracts\Config\ConfigurationInterface;
use PHPdot\Contracts\Package\Definitions;
use PHPdot\Contracts\Package\DefinitionsProviderInterface;
use PHPdot\Contracts\Package\ManifestInterface;
use PHPdot\Contracts\Server\WorkerMemoryInterface;
use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Adapter\RedisSubscriber;
use PHPdot\Realtime\Adapter\TableAdapter;
use PHPdot\Realtime\Bridge\DedicatedRedisSubscription;
use PHPdot\Realtime\Bridge\RedisConnectionCommands;
use PHPdot\Realtime\Bridge\Wired;
use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Contract\Adapter;
use PHPdot\Realtime\Contract\RedisCommands;
use PHPdot\Realtime\Contract\RedisSubscription;
use PHPdot\Realtime\Exception\InvalidConfigurationException;
use PHPdot\Realtime\Maintenance\ClusterMaintenance;
use PHPdot\Realtime\Sender\ProcessSender;
use PHPdot\Redis\Config\RedisConnectionsConfig;
use PHPdot\Redis\RedisConnection;
use PHPdot\Server\BootId;
use PHPdot\Server\Cluster\Heartbeat;
use PHPdot\Server\Config\HttpServerConfig;
use PHPdot\Server\Config\ServerConfig;
use Psr\Container\ContainerInterface;
use Swoole\Coroutine;

#[Definitions]
final class RealtimeDefinitions implements DefinitionsProviderInterface
{
    /**
     * @throws InvalidConfigurationException When the redis adapter is chosen and phpdot/redis is not installed
     */
    public static function definitions(ConfigurationInterface $config, ManifestInterface $manifest): array
    {
        $realtime = $config->dto('realtime', RealtimeConfig::class);

        $definitions = [
            Wire::class => singleton(static fn(): Wire => new Wire($realtime->encoding)),
            ProcessSender::class => singleton(static fn(ContainerInterface $c): ProcessSender => new ProcessSender(Wired::from($c, Wire::class))),
            Hub::class => singleton(static fn(ContainerInterface $c): Hub => new Hub(
                Wired::from($c, Adapter::class),
                Wired::from($c, ProcessSender::class),
                Wired::from($c, Wire::class),
                $realtime->presenceLeaveSeconds,
                $realtime->presencePerson,
            )),
            WorkerMemoryInterface::class => singleton(static fn(ContainerInterface $c): WorkerMemoryInterface => new WorkerMemory(
                $realtime->adapter === 'redis' ? Wired::from($c, RedisAdapter::class) : null,
                static fn(): float => hrtime(true) / 1e9,
            )),
            ClusterMaintenance::class => singleton(static fn(ContainerInterface $c): ClusterMaintenance => new ClusterMaintenance(
                Wired::from($c, Adapter::class),
                $realtime->clusterHeartbeatMs,
                $realtime->clusterLivenessSeconds,
                $realtime->clusterReapMs,
                $realtime->clusterReapLockSeconds,
            )),
        ];

        if ($realtime->adapter === 'table') {
            $definitions[Adapter::class] = singleton(static fn(ContainerInterface $c): Adapter => new TableAdapter(Wired::from($c, ProcessSender::class)));

            return $definitions;
        }

        if (!class_exists(RedisConnection::class)) {
            throw InvalidConfigurationException::forField('adapter', 'the redis adapter needs phpdot/redis; install it or choose "table"');
        }

        if (!class_exists(BootId::class)) {
            throw InvalidConfigurationException::forField('adapter', 'the redis adapter names each node by its server (host, port, boot); install phpdot/server or choose "table"');
        }

        $connection = $realtime->connection;
        $id = $config->dto('redis', RedisConnectionsConfig::class)->idOf($connection, 'config/realtime.php');

        $definitions[RedisAdapter::class] = singleton(static fn(ContainerInterface $c): RedisAdapter => new RedisAdapter(
            connect: static fn(): RedisCommands => new RedisConnectionCommands(
                static fn(): RedisConnection => Wired::from($c, RedisConnection::class, $id),
            ),
            sender: Wired::from($c, ProcessSender::class),
            nodeId: Heartbeat::identity(Wired::from($c, ServerConfig::class), Wired::from($c, HttpServerConfig::class)) . ':' . Wired::from($c, BootId::class),
            prefix: $realtime->prefix,
            personKey: $realtime->presencePerson,
        ));
        $definitions[Adapter::class] = singleton(static fn(ContainerInterface $c): Adapter => Wired::from($c, RedisAdapter::class));
        $definitions[RedisSubscriber::class] = singleton(static function (ContainerInterface $c) use ($connection): RedisSubscriber {
            $redis = Wired::from($c, RedisConnectionsConfig::class);
            $settings = $redis->settings($connection ?? $redis->default);

            return new RedisSubscriber(
                adapter: Wired::from($c, RedisAdapter::class),
                subscriptions: static fn(): RedisSubscription => new DedicatedRedisSubscription(
                    static fn(): RedisConnection => new RedisConnection($settings),
                ),
                backoff: static function (): void {
                    Coroutine::sleep(1.0);
                },
            );
        });

        return $definitions;
    }
}
