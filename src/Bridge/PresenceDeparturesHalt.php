<?php

declare(strict_types=1);

/**
 * At worker exit, stops the departures' timer and tells the departures still waiting.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Bridge;

use PHPdot\Server\Attribute\ServerListener;
use PHPdot\Server\Event\WorkerExiting;

#[ServerListener]
final class PresenceDeparturesHalt
{
    public function __construct(private readonly PresenceDepartures $departures) {}

    /**
     * @param WorkerExiting $event The lifecycle event
     *
     * @return void
     */
    public function __invoke(WorkerExiting $event): void
    {
        $this->departures->halt();
    }
}
