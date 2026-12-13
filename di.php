<?php

declare(strict_types=1);

/**
 * The realtime wiring for an application served by phpdot/server over Redis: the adapter, the
 * relay subscriber, the cluster maintenance and the hub. The application sets only
 * config/realtime.php; it overrides any of these by binding the same id.
 *
 * The node id is the server's cluster identity and its boot id, so every worker of one start
 * is the same node: BootId is a singleton minted in the master before the workers fork.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

use function PHPdot\Container\singleton;

use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Adapter\RedisSubscriber;
use PHPdot\Realtime\Bridge\DedicatedRedisSubscription;
use PHPdot\Realtime\Bridge\RedisConnectionCommands;
use PHPdot\Realtime\Bridge\Wired;
use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Contract\Adapter;
use PHPdot\Realtime\Contract\RedisCommands;
use PHPdot\Realtime\Contract\RedisSubscription;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\Maintenance\ClusterMaintenance;
use PHPdot\Realtime\Sender\ProcessSender;
use PHPdot\Redis\Config\RedisConfig;
use PHPdot\Redis\RedisConnection;
use PHPdot\Server\BootId;
use PHPdot\Server\Cluster\Heartbeat;
use PHPdot\Server\Config\HttpServerConfig;
use PHPdot\Server\Config\ServerConfig;
use Psr\Container\ContainerInterface;
use Swoole\Coroutine;

return [
    RedisAdapter::class => singleton(static fn(ContainerInterface $c): RedisAdapter => new RedisAdapter(
        connect: static fn(): RedisCommands => new RedisConnectionCommands(
            static fn(): RedisConnection => Wired::from($c, RedisConnection::class),
        ),
        sender: Wired::from($c, ProcessSender::class),
        nodeId: Heartbeat::identity(Wired::from($c, ServerConfig::class), Wired::from($c, HttpServerConfig::class)) . ':' . Wired::from($c, BootId::class),
        prefix: Wired::from($c, RealtimeConfig::class)->prefix,
    )),

    Adapter::class => singleton(static fn(ContainerInterface $c): Adapter => Wired::from($c, RedisAdapter::class)),

    RedisSubscriber::class => singleton(static fn(ContainerInterface $c): RedisSubscriber => new RedisSubscriber(
        adapter: Wired::from($c, RedisAdapter::class),
        subscriptions: static fn(): RedisSubscription => new DedicatedRedisSubscription(
            static fn(): RedisConnection => new RedisConnection(Wired::from($c, RedisConfig::class)),
        ),
        backoff: static function (): void {
            Coroutine::sleep(1.0);
        },
    )),

    ClusterMaintenance::class => singleton(static fn(ContainerInterface $c): ClusterMaintenance => new ClusterMaintenance(
        Wired::from($c, Adapter::class),
    )),

    Hub::class => singleton(static fn(ContainerInterface $c): Hub => new Hub(
        Wired::from($c, Adapter::class),
        Wired::from($c, ProcessSender::class),
    )),
];
