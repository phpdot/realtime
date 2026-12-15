<?php

declare(strict_types=1);

/**
 * The line's encoding: JSON text frames, or the same frame packed as MessagePack in binary frames, both ways; what a
 * page sends is read as plain values only.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit;

use PHPdot\Realtime\Adapter\RedisAdapter;
use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Event;
use PHPdot\Realtime\Exception\InvalidConfigurationException;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\Sender\ProcessSender;
use PHPdot\Realtime\Tests\Support\FakeRedis;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPdot\Realtime\Tests\Support\WakingUp;
use PHPdot\Realtime\Wire;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;

final class WireTest extends TestCase
{
    private const string FRAME = '{"event":"ack","data":{"ack":2,"result":"<span data-live=\"auth.name\">Ann é</span>","list":[1,2],"none":null,"half":1.5}}';

    #[Test]
    public function jsonFramesGoAndComeAsTheyAre(): void
    {
        $wire = new Wire('json');

        self::assertFalse($wire->binary());
        self::assertSame(self::FRAME, $wire->send(self::FRAME));
        self::assertSame(
            ['event' => 'auth.name', 'channel' => null, 'data' => ['id' => 'u1'], 'ack' => 3],
            $wire->receive('{"event":"auth.name","data":{"id":"u1"},"ack":3}'),
        );
    }

    #[Test]
    public function msgpackFramesAreTheSameFramePacked(): void
    {
        $wire = new Wire('msgpack');
        $sent = $wire->send(self::FRAME);

        self::assertTrue($wire->binary());
        self::assertStringNotContainsString('"event"', $sent);
        self::assertSame(json_decode(self::FRAME, true), self::unpacked($sent));
        self::assertSame($sent, $wire->send(self::FRAME), 'a frame sent to many sockets is the same bytes');
        self::assertNotSame($sent, $wire->send(Event::encode('pong')));
    }

    #[Test]
    public function msgpackFramesFromThePageAreRead(): void
    {
        $wire = new Wire('msgpack');
        $packed = self::packed(['event' => 'auth.name', 'data' => ['id' => 'u1'], 'ack' => 3]);

        self::assertSame(['event' => 'auth.name', 'channel' => null, 'data' => ['id' => 'u1'], 'ack' => 3], $wire->receive($packed));
        self::assertSame('ping', $wire->receive(self::packed(['event' => 'ping']))['event'] ?? null);
    }

    #[Test]
    public function whatIsNotAFrameInTheEncodingIsNothing(): void
    {
        $json = new Wire('json');
        $msgpack = new Wire('msgpack');

        self::assertNull($json->receive(self::packed(['event' => 'ping'])));
        self::assertNull($msgpack->receive('{"event":"ping"}'));
        self::assertNull($msgpack->receive("\xc1\xff\x00"));
        self::assertNull($msgpack->receive(''));
        self::assertNull($msgpack->receive(self::packed(['data' => 1])));
    }

    #[Test]
    public function aPageNeverMakesTheServerBuildAnObject(): void
    {
        $previous = ini_set('msgpack.php_only', '1');
        $phpForm = msgpack_pack(['event' => 'auth.name', 'data' => new WakingUp()]);
        ini_set('msgpack.php_only', (string) $previous);
        WakingUp::$woken = 0;

        $read = new Wire('msgpack')->receive($phpForm);

        self::assertSame(0, WakingUp::$woken, 'no object was built from what the page sent');
        self::assertSame('auth.name', $read['event'] ?? null);
        self::assertIsArray($read['data'] ?? null);
    }

    #[Test]
    public function mapsAreReadAsArraysWhateverTheProcessSettings(): void
    {
        $previous = ini_set('msgpack.assoc', '0');

        try {
            $read = new Wire('msgpack')->receive(self::packed(['event' => 'auth.name', 'data' => ['id' => 'u1']]));
            $after = ini_get('msgpack.assoc');
        } finally {
            ini_set('msgpack.assoc', (string) $previous);
        }

        self::assertSame(['event' => 'auth.name', 'channel' => null, 'data' => ['id' => 'u1'], 'ack' => null], $read);
        self::assertSame('0', $after, 'the process setting is put back');
    }

    #[Test]
    public function anEmptyObjectFromTheServerArrivesAsAnEmptyListOnAMsgpackLine(): void
    {
        self::assertSame(['event' => 'x', 'data' => []], self::unpacked(new Wire('msgpack')->send('{"event":"x","data":{}}')));
    }

    #[Test]
    public function anUnknownEncodingStopsTheBoot(): void
    {
        $this->expectException(InvalidConfigurationException::class);

        new Wire('yaml');
    }

    #[Test]
    public function theConfigOnlyAcceptsTheKnownEncodings(): void
    {
        self::assertSame('json', new RealtimeConfig()->encoding);
        self::assertSame('msgpack', new RealtimeConfig(encoding: 'msgpack')->encoding);

        $this->expectException(InvalidConfigurationException::class);

        new RealtimeConfig(encoding: 'xml');
    }

    #[Test]
    public function everyFrameLeavesTheProcessInTheLinesEncoding(): void
    {
        $sockets = new FakeSender();
        $sender = new ProcessSender(new Wire('msgpack'));
        $sender->reach($sockets);

        $sender->pushWs(1, self::FRAME);
        $sender->pushWs(1, "\x81\xa1x\x01", true);

        self::assertSame([true, true], $sockets->binary[1]);
        self::assertSame(json_decode(self::FRAME, true), self::unpacked($sockets->sent[1][0]));
        self::assertSame("\x81\xa1x\x01", $sockets->sent[1][1], 'a payload already encoded is pushed as given');
    }

    #[Test]
    public function theBusBetweenNodesStaysJsonAndTheLineGetsMsgpack(): void
    {
        $redis = new FakeRedis();
        $sockets = new FakeSender();
        $sender = new ProcessSender(new Wire('msgpack'));
        $sender->reach($sockets);
        $adapter = new RedisAdapter(static fn(): FakeRedis => $redis, $sender, 'nodeA');
        $hub = new Hub($adapter, $sender, new Wire('msgpack'));

        $adapter->add(7, ['u:1']);
        $hub->to('u:1')->emit('row.changed', ['id' => 'u1', 'name' => 'Ann']);

        $envelope = $redis->published[0]['message'] ?? '';
        self::assertIsArray(json_decode($envelope, true), 'the bus carries JSON');

        $adapter->deliver($envelope);

        self::assertSame([true], $sockets->binary[7]);
        self::assertSame(['event' => 'row.changed', 'data' => ['id' => 'u1', 'name' => 'Ann']], self::unpacked($sockets->sent[7][0]));
        self::assertSame('row.changed', $hub->receive($sockets->sent[7][0])['event'] ?? null);
    }

    private static function packed(mixed $value): string
    {
        return msgpack_pack($value);
    }

    private static function unpacked(string $bytes): mixed
    {
        return msgpack_unpack($bytes);
    }
}
