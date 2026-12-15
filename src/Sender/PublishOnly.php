<?php

declare(strict_types=1);

/**
 * The sender of a process that holds no sockets itself: a console command, a drain. It can
 * only publish — every worker then delivers to its own sockets — so nothing is ever pushed,
 * pinged or closed from here.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Sender;

use PHPdot\Contracts\Server\ConnectionSenderInterface;

final class PublishOnly implements ConnectionSenderInterface
{
    public function pushWs(int $fd, string $frame, bool $binary = false): bool
    {
        return false;
    }

    public function pingWs(int $fd): bool
    {
        return false;
    }

    public function disconnect(int $fd, int $code = 1000, string $reason = ''): bool
    {
        return false;
    }

    public function exists(int $fd): bool
    {
        return false;
    }
}
