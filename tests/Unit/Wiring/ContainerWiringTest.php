<?php

declare(strict_types=1);

/**
 * The package's provider is all an application served over Redis needs: it sets a prefix and
 * resolves the hub and the listeners.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit\Wiring;

use PHPdot\Config\Configuration;
use PHPdot\Container\Attribute\Binds;
use PHPdot\Container\ContainerBuilder;
use PHPdot\Container\ScopedContainer;

use function PHPdot\Container\singleton;

use PHPdot\Contracts\Server\ConnectionSenderInterface;
use PHPdot\Package\PackageManager;
use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Adapter\RedisSubscriber;
use PHPdot\Realtime\Adapter\TableAdapter;
use PHPdot\Realtime\Bridge\MaintenanceTick;
use PHPdot\Realtime\Bridge\RelayListener;
use PHPdot\Realtime\Bridge\SocketHeartbeat;
use PHPdot\Realtime\Bridge\SocketHeartbeatHalt;
use PHPdot\Realtime\Bridge\SocketStandingCheck;
use PHPdot\Realtime\Bridge\SocketStandingHalt;
use PHPdot\Realtime\Bridge\TableBeforeFork;
use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Contract\Adapter;
use PHPdot\Realtime\Exception\InvalidConfigurationException;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\Maintenance\ClusterMaintenance;
use PHPdot\Realtime\RealtimeDefinitions;
use PHPdot\Realtime\Sender\ProcessSender;
use PHPdot\Realtime\Tests\Support\FakeContainer;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPdot\Redis\Config\RedisConnectionsConfig;
use PHPdot\Redis\Exception\RedisException;
use PHPdot\Server\BootId;
use PHPdot\Server\Config\HttpServerConfig;
use PHPdot\Server\Config\ServerConfig;
use PHPdot\Server\Event\ServerStarting;
use PHPdot\Server\Server;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use ReflectionAttribute;
use ReflectionClass;
use ReflectionProperty;

final class ContainerWiringTest extends TestCase
{
    #[Test]
    public function theHubIsBuiltOverRedisWithThePrefixFromConfigAndTheServersNodeId(): void
    {
        $container = $this->container();

        $hub = $container->get(Hub::class);
        self::assertInstanceOf(Hub::class, $hub);
        $adapter = $hub->adapter();

        self::assertInstanceOf(RedisAdapter::class, $adapter);
        self::assertSame('chat:rt:broadcast', $adapter->broadcastChannel());
        self::assertSame('edge-1:b00t1d00', new ReflectionProperty(RedisAdapter::class, 'nodeId')->getValue($adapter));
        self::assertSame($adapter, $container->get(Adapter::class), 'one adapter for the whole process');
        self::assertSame($hub, $container->get(Hub::class));
    }

    #[Test]
    public function withoutANodeIdTheServersHostAndPortNameTheNode(): void
    {
        $container = $this->container(app: [ServerConfig::class => new ServerConfig()]);
        $adapter = $container->get(Adapter::class);

        self::assertInstanceOf(RedisAdapter::class, $adapter);
        self::assertSame(gethostname() . ':9501:b00t1d00', new ReflectionProperty(RedisAdapter::class, 'nodeId')->getValue($adapter));
    }

    #[Test]
    public function everyListenerResolvesWithNothingElseBound(): void
    {
        $container = $this->container();

        self::assertInstanceOf(RedisSubscriber::class, $container->get(RedisSubscriber::class));
        self::assertInstanceOf(RelayListener::class, $container->get(RelayListener::class));
        self::assertInstanceOf(MaintenanceTick::class, $container->get(MaintenanceTick::class));
        self::assertInstanceOf(SocketHeartbeat::class, $container->get(SocketHeartbeat::class));
        self::assertInstanceOf(SocketHeartbeatHalt::class, $container->get(SocketHeartbeatHalt::class));
        self::assertInstanceOf(SocketStandingHalt::class, $container->get(SocketStandingHalt::class));

        $maintenance = $container->get(ClusterMaintenance::class);
        self::assertInstanceOf(ClusterMaintenance::class, $maintenance);
        self::assertTrue($maintenance->required());

        $standing = $container->get(SocketStandingCheck::class);
        self::assertInstanceOf(SocketStandingCheck::class, $standing);
        self::assertFalse($standing->required(), 'nothing is bound to ask');
    }

    #[Test]
    public function theHubAndTheAdapterShareTheProcessSender(): void
    {
        $container = $this->container();
        $sockets = new FakeSender();
        $hub = $container->get(Hub::class);
        $sender = $container->get(ProcessSender::class);
        self::assertInstanceOf(Hub::class, $hub);
        self::assertInstanceOf(ProcessSender::class, $sender);

        $hub->direct(7)->emit('before');
        $sender->reach($sockets);
        $hub->direct(7)->emit('after');
        $hub->disconnectFd(7, 4401, 'signed out');

        self::assertSame(['after'], $sockets->eventNamesTo(7), 'until the worker starts the process only publishes');
        self::assertSame([['fd' => 7, 'code' => 4401, 'reason' => 'signed out']], $sockets->disconnected);
    }

    #[Test]
    public function theDefaultTableAdapterNeedsNothingOutsideAndNoMaintenance(): void
    {
        $container = $this->container(['prefix' => 'chat:rt']);

        $hub = $container->get(Hub::class);
        self::assertInstanceOf(Hub::class, $hub);
        self::assertInstanceOf(TableAdapter::class, $hub->adapter());
        self::assertSame($hub->adapter(), $container->get(Adapter::class));

        $maintenance = $container->get(ClusterMaintenance::class);
        self::assertInstanceOf(ClusterMaintenance::class, $maintenance);
        self::assertFalse($maintenance->required());
    }

    #[Test]
    public function theTableIsBuiltBeforeTheForkAndTheRedisAdapterIsNot(): void
    {
        $built = 0;
        $counted = [Adapter::class => singleton(static function () use (&$built): Adapter {
            $built++;

            return new TableAdapter(new FakeSender(), 16, 16);
        })];
        $starting = new ServerStarting(new Server(new FakeContainer(), new ServerConfig(workerNum: 1)));

        $table = $this->container(['prefix' => 'chat:rt'], $counted)->get(TableBeforeFork::class);
        self::assertInstanceOf(TableBeforeFork::class, $table);
        $table($starting);
        self::assertSame(1, $built, 'the table adapter exists before the workers fork');

        $redis = $this->container(app: $counted)->get(TableBeforeFork::class);
        self::assertInstanceOf(TableBeforeFork::class, $redis);
        $redis($starting);
        self::assertSame(1, $built, 'the redis adapter is built in each worker, never before the fork');
    }

    #[Test]
    public function theClusterTimingsComeFromConfig(): void
    {
        $maintenance = $this->container(['adapter' => 'redis', 'prefix' => 'chat:rt', 'clusterHeartbeatMs' => 2_000, 'clusterReapMs' => 4_000])->get(ClusterMaintenance::class);
        self::assertInstanceOf(ClusterMaintenance::class, $maintenance);

        self::assertSame([2_000, 4_000], [$maintenance->heartbeatIntervalMs(), $maintenance->reapIntervalMs()]);
    }

    #[Test]
    public function anUnknownAdapterStopsTheBootNamingThoseAllowed(): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage('it must be one of table, redis, "memory" given');

        $this->container(['adapter' => 'memory']);
    }

    #[Test]
    public function processSenderIsTheOneConnectionSender(): void
    {
        $binds = array_map(
            static fn(ReflectionAttribute $attribute): mixed => $attribute->getArguments()[0] ?? null,
            new ReflectionClass(ProcessSender::class)->getAttributes(Binds::class),
        );

        self::assertSame([ConnectionSenderInterface::class], $binds, "the sender every socket write goes through; server's registry binds nothing");
    }

    #[Test]
    public function aConnectionRedisDoesNotDefineStopsTheBoot(): void
    {
        $this->expectException(RedisException::class);
        $this->expectExceptionMessage("config/realtime.php names the Redis connection 'mistyped'");

        $this->container(['adapter' => 'redis', 'connection' => 'mistyped']);
    }

    /**
     * @param array<string, mixed> $realtime config/realtime.php
     * @param array<string, mixed> $app What the application binds after the package
     */
    private function container(array $realtime = ['adapter' => 'redis', 'prefix' => 'chat:rt'], array $app = []): ScopedContainer
    {
        $dir = sys_get_temp_dir() . '/phpdot_realtime_wiring_' . uniqid();
        mkdir($dir);
        file_put_contents($dir . '/realtime.php', '<?php return ' . var_export($realtime, true) . ';');
        $config = new Configuration($dir);

        try {
            $definitions = RealtimeDefinitions::definitions($config, new PackageManager($dir)->loadedManifest());
        } finally {
            exec('rm -rf ' . escapeshellarg($dir));
        }

        return new ContainerBuilder()
            ->scanAttributesIn(dirname(__DIR__, 3) . '/src')
            ->addDefinitions($definitions)
            ->addDefinitions([
                RealtimeConfig::class => $config->dto('realtime', RealtimeConfig::class),
                RedisConnectionsConfig::class => new RedisConnectionsConfig(),
                ServerConfig::class => new ServerConfig(nodeId: 'edge-1'),
                HttpServerConfig::class => new HttpServerConfig(port: 9501),
                BootId::class => new BootId('b00t1d00'),
                ...$app,
            ])
            ->build();
    }
}
