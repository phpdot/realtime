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
     * Answers new identity objects instead of the ones it was given, as another implementer may.
     */
    public bool $rebuilds = false;

    /**
     * @param list<SocketIdentity> $revoked The identities whose standing ended
     */
    public function __construct(public array $revoked = []) {}

    public function revoked(array $identities): array
    {
        $this->asked[] = $identities;

        if ($this->broken) {
            throw new RuntimeException('the session store is unreachable');
        }

        $ended = array_values(array_filter($identities, fn(SocketIdentity $identity): bool => array_any(
            $this->revoked,
            static function (SocketIdentity $revoked) use ($identity): bool {
                $given = $identity->attributes;
                $named = $revoked->attributes;
                ksort($given);
                ksort($named);

                return $revoked->id === $identity->id && $given === $named;
            },
        )));

        return $this->rebuilds ? array_map(static fn(SocketIdentity $identity): SocketIdentity => new SocketIdentity($identity->id, array_reverse($identity->attributes, true)), $ended) : $ended;
    }
}
