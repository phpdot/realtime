<?php

declare(strict_types=1);

/**
 * Stops the standing check when the worker exits, so its timer and a round in flight never
 * hold the worker's drain.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Bridge;

use PHPdot\Server\Attribute\ServerListener;
use PHPdot\Server\Event\WorkerExiting;

#[ServerListener]
final class SocketStandingHalt
{
    public function __construct(private readonly SocketStandingCheck $check) {}

    /**
     * @param WorkerExiting $event The lifecycle event
     *
     * @return void
     */
    public function __invoke(WorkerExiting $event): void
    {
        $this->check->halt();
    }
}
