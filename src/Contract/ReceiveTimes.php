<?php

declare(strict_types=1);

/**
 * What a sender may know beside how to send: when a socket's client was last heard at all.
 *
 * A browser answers a WebSocket ping by itself, and the server keeps that answer from the application. Whoever only
 * counts messages takes a page that listens for one that is gone.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Contract;

interface ReceiveTimes
{
    /**
     * When the last bytes of any kind came from this socket.
     *
     * @param int $fd
     *
     * @return float|null As microtime(true) gives it; null when the socket or the time is not known
     */
    public function lastReceived(int $fd): float|null;
}
