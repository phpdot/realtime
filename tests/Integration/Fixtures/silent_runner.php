<?php

declare(strict_types=1);

/**
 * A real server whose sockets belong to the package's own wiring: the container builds the hub, and the package's
 * listeners reach the worker's sockets and beat. The application adds the three calls a transport owes the hub and
 * nothing for the heartbeat but config/realtime.php. Launched by SilentSocketTest; argv is port, mode (base or process).
 */

use PHPdot\Config\Configuration;
use PHPdot\Container\ContainerBuilder;
use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\Contracts\Server\WebSocketHandlerInterface;
use PHPdot\Http\Factory\ResponseFactory;
use PHPdot\Package\PackageManager;
use PHPdot\Realtime\Bridge\SocketHeartbeat;
use PHPdot\Realtime\Bridge\SocketHeartbeatHalt;
use PHPdot\Realtime\Bridge\TableBeforeFork;
use PHPdot\Realtime\Bridge\WorkerSockets;
use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\RealtimeDefinitions;
use PHPdot\Realtime\Tests\Support\FakeContainer;
use PHPdot\Realtime\Tests\Support\RecordingTracer;
use PHPdot\Server\Config\HttpServerConfig;
use PHPdot\Server\Config\ServerConfig;
use PHPdot\Server\Event\ServerStarting;
use PHPdot\Server\Event\WorkerExiting;
use PHPdot\Server\Event\WorkerStarted;
use PHPdot\Server\Http\HttpServer;
use PHPdot\Server\Listener\ListenerBridge;
use PHPdot\Server\Server;
use Psr\Container\ContainerInterface;
use Psr\Http\Message\ResponseInterface;
use Psr\Http\Message\ServerRequestInterface;
use Psr\Http\Server\RequestHandlerInterface;

$autoload = __DIR__;
while (!is_file($autoload . '/vendor/autoload.php') && dirname($autoload) !== $autoload) {
    $autoload = dirname($autoload);
}
require $autoload . '/vendor/autoload.php';

$port = (int) ($argv[1] ?? 0);
$mode = ($argv[2] ?? 'base') === 'base' ? SWOOLE_BASE : SWOOLE_PROCESS;

$configuration = new Configuration(__DIR__ . '/config');
$traced = new FakeContainer([TracerInterface::class => new RecordingTracer()]);
$http = new HttpServerConfig(host: '127.0.0.1', port: $port);
$config = new ServerConfig(workerNum: 1, mode: $mode);
$server = new Server($traced, $config);
$server->attach(new HttpServer($traced, new ResponseFactory(), $http));

$container = new ContainerBuilder()
    ->scanAttributesIn(dirname(__DIR__, 3) . '/src')
    ->addDefinitions(RealtimeDefinitions::definitions($configuration, new PackageManager(__DIR__)->loadedManifest()))
    ->addDefinitions([
        RealtimeConfig::class => $configuration->dto('realtime', RealtimeConfig::class),
        ServerConfig::class => $config,
        HttpServerConfig::class => $http,
        Server::class => $server,
    ])
    ->build();

$server->events()->subscribe(new ListenerBridge($container, [
    ServerStarting::class => [TableBeforeFork::class],
    WorkerStarted::class => [WorkerSockets::class, SocketHeartbeat::class],
    WorkerExiting::class => [SocketHeartbeatHalt::class],
]));

$server->serve(new class ($container) implements RequestHandlerInterface, WebSocketHandlerInterface {
    public function __construct(private readonly ContainerInterface $container) {}

    public function handle(ServerRequestInterface $request): ResponseInterface
    {
        return new ResponseFactory()->createResponse(200);
    }

    public function handleWsOpen(int $fd, ServerRequestInterface $request, Closure $send, Closure $sendBinary, Closure $close): bool
    {
        $this->hub()->handleOpen($fd, $request);

        return true;
    }

    public function handleWsMessage(int $fd, string $data, int $opcode): void
    {
        $this->hub()->touch($fd);
        $this->hub()->direct($fd)->emit('received', $opcode);
    }

    public function handleWsClose(int $fd, int $code, string $reason): void
    {
        $this->hub()->handleClose($fd);
    }

    private function hub(): Hub
    {
        $hub = $this->container->get(Hub::class);

        return $hub instanceof Hub ? $hub : throw new LogicException('The container holds no hub.');
    }
});
