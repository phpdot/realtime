<?php

declare(strict_types=1);

/**
 * Who of the people asked about is here, and the moment it was looked: what a page was told later than that is newer.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime;

final readonly class Here
{
    /**
     * @param string $at An instant in UTC, to the microsecond
     * @param list<string> $people By the value they were asked about with
     */
    public function __construct(
        public string $at,
        public array $people,
    ) {}

    /**
     * Whether this one is, by the value they were asked about with.
     */
    public function has(string $person): bool
    {
        return in_array($person, $this->people, true);
    }
}
