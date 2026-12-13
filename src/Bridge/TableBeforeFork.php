<?php

declare(strict_types=1);

/**
 * TableBeforeFork — builds the table adapter in the master before the workers fork, so its Swoole\Table is the one
 * shared memory every worker reads; built later, each worker would hold its own table and rooms would not cross
 * workers. Does nothing for the redis adapter.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Bridge;

use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Contract\Adapter;
use PHPdot\Server\Attribute\ServerListener;
use PHPdot\Server\Event\ServerStarting;
use Psr\Container\ContainerInterface;

#[ServerListener]
final readonly class TableBeforeFork
{
    public function __construct(
        private ContainerInterface $container,
    ) {}

    /**
     * @param ServerStarting $event The lifecycle event
     *
     * @return void
     */
    public function __invoke(ServerStarting $event): void
    {
        if (Wired::from($this->container, RealtimeConfig::class)->adapter === 'table') {
            Wired::from($this->container, Adapter::class);
        }
    }
}
