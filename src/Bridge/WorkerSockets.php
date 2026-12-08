<?php

declare(strict_types=1);

/**
 * Tells the process sender it is in a worker: from here on it reaches the worker's sockets
 * through the server's connection registry.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Bridge;

use PHPdot\Realtime\Sender\ProcessSender;
use PHPdot\Server\Attribute\ServerListener;
use PHPdot\Server\Connection\ConnectionRegistry;
use PHPdot\Server\Event\WorkerStarted;

#[ServerListener]
final class WorkerSockets
{
    public function __construct(
        private readonly ProcessSender $sender,
        private readonly ConnectionRegistry $registry,
    ) {}

    /**
     * @param WorkerStarted $event The lifecycle event
     *
     * @return void
     */
    public function __invoke(WorkerStarted $event): void
    {
        $this->sender->reach($this->registry);
    }
}
