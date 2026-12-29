<?php

declare(strict_types=1);

/**
 * The rooms one local socket is in, held where the socket lives: every change starts from here, never from what the
 * store answered before the last change of the same socket reached it.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Adapter;

final class HeldRooms
{
    /**
     * Every room the store may have it in, one whose writing failed included, so that its close takes it out of all.
     *
     * @var list<string>
     */
    public array $rooms = [];

    /**
     * Those it is seen in.
     *
     * @var list<string>
     */
    public array $seen = [];

    /**
     * Those it left while the store failed, which may have it there still: its close takes them out.
     *
     * @var list<string>
     */
    public array $left = [];

    /**
     * Its close has begun: whatever is still on its way to the store is taken out again.
     */
    public bool $isClosed = false;
}
