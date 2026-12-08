<?php

declare(strict_types=1);

/**
 * Takes a service from the container for the package's di.php, as the class it was asked for.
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
     * @param class-string<T> $id
     *
     * @throws WiringException When the container holds something else under that id
     *
     * @return T
     */
    public static function from(ContainerInterface $container, string $id): object
    {
        $service = $container->get($id);

        if (!$service instanceof $id) {
            throw WiringException::notA($id, $service);
        }

        return $service;
    }
}
