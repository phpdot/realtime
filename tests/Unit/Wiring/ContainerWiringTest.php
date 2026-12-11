<?php

declare(strict_types=1);

/**
 * The package's di.php is all an application served over Redis needs: it sets a prefix and
 * resolves the hub and the listeners.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit\Wiring;

use PHPdot\Container\ContainerBuilder;

use function PHPdot\Container\singleton;

use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Adapter\RedisSubscriber;
use PHPdot\Realtime\Adapter\TableAdapter;
use PHPdot\Realtime\Bridge\MaintenanceTick;
use PHPdot\Realtime\Bridge\RelayListener;
use PHPdot\Realtime\Bridge\SocketHeartbeat;
use PHPdot\Realtime\Bridge\SocketHeartbeatHalt;
use PHPdot\Realtime\Bridge\SocketStandingCheck;
use PHPdot\Realtime\Bridge\SocketStandingHalt;
use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Contract\Adapter;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\Maintenance\ClusterMaintenance;
use PHPdot\Realtime\Sender\ProcessSender;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPdot\Server\BootId;
use PHPdot\Server\Config\HttpServerConfig;
use PHPdot\Server\Config\ServerConfig;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Psr\Container\ContainerInterface;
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
        $container = $this->container([ServerConfig::class => new ServerConfig()]);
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
    public function anApplicationOverridesTheAdapterByBindingIt(): void
    {
        $container = $this->container([
            Adapter::class => singleton(static fn(ContainerInterface $c): Adapter => new TableAdapter(new FakeSender())),
        ]);

        $hub = $container->get(Hub::class);
        self::assertInstanceOf(Hub::class, $hub);
        self::assertInstanceOf(TableAdapter::class, $hub->adapter());

        $maintenance = $container->get(ClusterMaintenance::class);
        self::assertInstanceOf(ClusterMaintenance::class, $maintenance);
        self::assertFalse($maintenance->required());
    }

    /**
     * @param array<string, mixed> $app What the application binds after the package
     */
    private function container(array $app = []): ContainerInterface
    {
        $definitions = require dirname(__DIR__, 3) . '/di.php';
        self::assertIsArray($definitions);
        $wired = [];

        foreach ($definitions as $id => $definition) {
            self::assertIsString($id);
            $wired[$id] = $definition;
        }

        return new ContainerBuilder()
            ->addDefinitions($wired)
            ->addDefinitions([
                RealtimeConfig::class => new RealtimeConfig(prefix: 'chat:rt'),
                ServerConfig::class => new ServerConfig(nodeId: 'edge-1'),
                HttpServerConfig::class => new HttpServerConfig(port: 9501),
                BootId::class => new BootId('b00t1d00'),
                ...$app,
            ])
            ->build();
    }
}
