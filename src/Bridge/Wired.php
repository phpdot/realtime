<?php

declare(strict_types=1);

/**
 * Takes a service from the container for the package's provider, as the class it was asked for.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Bridge;

use PHPdot\Realtime\Exception\WiringException;
use Psr\Container\ContainerInterface;

final class Wired
{
    /**
     * @template T of object
     *
     * @param ContainerInterface $container
     * @param class-string<T> $type What the entry must be
     * @param string|null $id The container id, when it is not the type itself (a named connection)
     *
     * @throws WiringException When the container holds something else under that id
     *
     * @return T
     */
    public static function from(ContainerInterface $container, string $type, string|null $id = null): object
    {
        $service = $container->get($id ?? $type);

        if (!$service instanceof $type) {
            throw WiringException::notA($type, $service);
        }

        return $service;
    }
}
