<?php

declare(strict_types=1);

/**
 * Answers which identities no longer stand, and remembers what it was asked.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Support;

use PHPdot\Contracts\Realtime\SocketIdentity;
use PHPdot\Contracts\Realtime\SocketStandingInterface;
use RuntimeException;

final class FakeStanding implements SocketStandingInterface
{
    /** @var list<list<SocketIdentity>> */
    public array $asked = [];

    public bool $broken = false;

    /**
     * @param list<string> $revoked
     */
    public function __construct(public array $revoked = []) {}

    public function revoked(array $identities): array
    {
        $this->asked[] = $identities;

        if ($this->broken) {
            throw new RuntimeException('the session store is unreachable');
        }

        return $this->revoked;
    }
}
