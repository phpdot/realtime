<?php

declare(strict_types=1);

/**
 * A page that only listens keeps its socket, because its browser answers the server's pings; a client that answers
 * nothing loses it. Real servers in processes of their own, driven over raw sockets.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Integration;

use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

final class SilentSocketTest extends TestCase
{
    /**
     * As Fixtures/config/realtime.php says, with a beat every second.
     */
    private const int SILENT_AFTER_SECONDS = 4;

    private const string PING = "\x89\x00";

    /**
     * A pong of no length, masked as a client's frames are.
     */
    private const string PONG = "\x8A\x80\x00\x00\x00\x00";

    /**
     * @var resource|null
     */
    private $process = null;

    private string $log = '';

    protected function tearDown(): void
    {
        if (is_resource($this->process)) {
            proc_terminate($this->process, SIGTERM);

            for ($i = 0; $i < 100 && proc_get_status($this->process)['running']; $i++) {
                usleep(50_000);
            }

            proc_terminate($this->process, SIGKILL);
            proc_close($this->process);
            $this->process = null;
        }

        if (is_file($this->log)) {
            unlink($this->log);
        }
    }

    /**
     * @return array<string, array{string}>
     */
    public static function modes(): array
    {
        return ['a worker that owns its sockets' => ['base'], 'a master that owns them all' => ['process']];
    }

    #[Test]
    #[DataProvider('modes')]
    public function thePageThatAnswersPingsStaysAndTheOneThatDoesNotIsClosed(string $mode): void
    {
        $port = $this->serve($mode);
        $sockets = ['listens' => $this->open($port), 'is gone' => $this->open($port)];
        $received = ['listens' => '', 'is gone' => ''];
        $pings = 0;
        $end = microtime(true) + self::SILENT_AFTER_SECONDS + 3;

        while ($sockets !== [] && ($left = $end - microtime(true)) > 0) {
            $ready = $sockets;
            $write = $except = null;

            if ((int) stream_select($ready, $write, $except, 0, (int) min(200_000, $left * 1_000_000)) === 0) {
                continue;
            }

            foreach ($ready as $who => $socket) {
                $bytes = (string) fread($socket, 1024);
                $received[$who] .= $bytes;

                if ($bytes === '') {
                    unset($sockets[$who]);
                } elseif ($who === 'listens') {
                    $answers = substr_count($bytes, self::PING);
                    $pings += $answers;
                    fwrite($socket, str_repeat(self::PONG, $answers));
                }
            }
        }

        $closed = "\x88" . chr(2 + strlen('heartbeat timeout')) . pack('n', 1001) . 'heartbeat timeout';

        self::assertStringEndsWith($closed, $received['is gone'], 'the one that answers nothing is closed as gone');
        self::assertSame(str_repeat(self::PING, $pings), $received['listens'], 'the page got pings and nothing else: ' . bin2hex($received['listens']));
        self::assertGreaterThan(self::SILENT_AFTER_SECONDS, $pings, 'it was pinged for longer than a silent one is kept');
        self::assertArrayHasKey('listens', $sockets, 'its connection stands');
    }

    private function serve(string $mode): int
    {
        $free = stream_socket_server('tcp://127.0.0.1:0');
        self::assertIsResource($free);
        $port = (int) substr((string) strrchr((string) stream_socket_get_name($free, false), ':'), 1);
        fclose($free);

        $this->log = sys_get_temp_dir() . '/phpdot_realtime_silent_' . getmypid() . '_' . $port . '.log';
        $process = proc_open(
            [PHP_BINARY, __DIR__ . '/Fixtures/silent_runner.php', (string) $port, $mode],
            [0 => ['file', '/dev/null', 'r'], 1 => ['file', $this->log, 'w'], 2 => ['file', $this->log, 'w']],
            $pipes,
        );
        self::assertIsResource($process);
        $this->process = $process;

        return $port;
    }

    /**
     * Opens a WebSocket, as often as the server needs to come up.
     *
     * @return resource
     */
    private function open(int $port)
    {
        $answer = '';

        for ($deadline = microtime(true) + 15; microtime(true) < $deadline; usleep(50_000)) {
            $socket = @stream_socket_client("tcp://127.0.0.1:{$port}", timeout: 1.0);

            if ($socket === false) {
                continue;
            }

            stream_set_timeout($socket, 2);
            fwrite($socket, "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                . 'Sec-WebSocket-Key: ' . base64_encode(random_bytes(16)) . "\r\nSec-WebSocket-Version: 13\r\n\r\n");
            $answer = '';

            while (!str_ends_with($answer, "\r\n\r\n") && ($byte = fread($socket, 1)) !== false && $byte !== '') {
                $answer .= $byte;
            }

            if (str_starts_with($answer, 'HTTP/1.1 101')) {
                stream_set_blocking($socket, false);

                return $socket;
            }

            fclose($socket);
        }

        self::fail("The server never opened a WebSocket; its last answer: {$answer}\n" . file_get_contents($this->log));
    }
}
