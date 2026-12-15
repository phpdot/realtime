<?php

declare(strict_types=1);

/**
 * Wire — the encoding of the frames on the line, as config/realtime.php chooses it.
 *
 * Inside the server a frame is always the JSON of Event::encode (rooms, the Redis bus and the adapters carry that).
 * On the line it is either that JSON as a text frame, or the same frame packed as MessagePack in a binary frame. This
 * is the one place that turns a frame into what the line carries and back; the page speaks the same encoding, told
 * by the layout. MessagePack is packed and read in its portable form only (never PHP's, which would build an object of
 * any class the sender names): what comes from a page is plain values, as with JSON. It is no secrecy: TLS protects
 * the line, and the server's rooms and checks protect the data.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime;

use Closure;
use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Exception\InvalidConfigurationException;
use PHPdot\Realtime\Exception\RealtimeException;

final class Wire
{
    private bool $binary;

    private string $lastFrame = '';

    private string $lastSent = '';

    /**
     * @param string $encoding json or msgpack
     *
     * @throws InvalidConfigurationException When the encoding is unknown, or msgpack without its extension
     */
    public function __construct(string $encoding = 'json')
    {
        if (!in_array($encoding, RealtimeConfig::ENCODINGS, true)) {
            $known = implode(', ', RealtimeConfig::ENCODINGS);

            throw InvalidConfigurationException::forField(
                'encoding',
                "it must be one of {$known}, \"{$encoding}\" given",
            );
        }

        if ($encoding === 'msgpack' && !function_exists('msgpack_pack')) {
            throw InvalidConfigurationException::forField(
                'encoding',
                'msgpack needs the msgpack extension; install it or choose "json"',
            );
        }

        $this->binary = $encoding === 'msgpack';
    }

    /**
     * Whether frames travel as binary frames.
     */
    public function binary(): bool
    {
        return $this->binary;
    }

    /**
     * Turn a frame (the JSON of Event::encode) into what the line carries. A frame sent to many sockets one after the
     * other is packed once.
     *
     * @param string $frame
     *
     * @throws RealtimeException When MessagePack cannot pack the frame
     *
     * @return string
     */
    public function send(string $frame): string
    {
        if (!$this->binary) {
            return $frame;
        }

        if ($frame !== $this->lastFrame) {
            $decoded = json_decode($frame, true, 512, JSON_THROW_ON_ERROR);
            $packed = self::portable(static fn(): string => msgpack_pack($decoded));

            if (!is_string($packed)) {
                throw new RealtimeException('The frame could not be packed as MessagePack.');
            }

            $this->lastSent = $packed;
            $this->lastFrame = $frame;
        }

        return $this->lastSent;
    }

    /**
     * Read what came on the line, in this encoding, into event + channel + data + ack.
     *
     * @param string $raw
     *
     * @return array{event: string, channel: string|null, data: mixed, ack: int|null}|null Null if it is not a frame.
     */
    public function receive(string $raw): null|array
    {
        if (!$this->binary) {
            return Event::decode($raw);
        }

        return Event::read(self::portable(static fn(): mixed => msgpack_unpack($raw)));
    }

    /**
     * Runs one pack or unpack in MessagePack's portable form (msgpack.php_only off, maps read as arrays): plain
     * values only, never PHP's own form that rebuilds an object of any class the bytes name. The settings are put
     * back at once; nothing yields in between, so no other coroutine sees them. A malformed input's warnings are not
     * the caller's: it is no frame.
     *
     * @param Closure(): mixed $work
     *
     * @return mixed
     */
    private static function portable(Closure $work): mixed
    {
        $phpOnly = ini_set('msgpack.php_only', '0');
        $assoc = ini_set('msgpack.assoc', '1');
        set_error_handler(static fn(): bool => true);

        try {
            return $work();
        } finally {
            restore_error_handler();

            if (is_string($phpOnly)) {
                ini_set('msgpack.php_only', $phpOnly);
            }

            if (is_string($assoc)) {
                ini_set('msgpack.assoc', $assoc);
            }
        }
    }
}
