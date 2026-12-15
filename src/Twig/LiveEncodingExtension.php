<?php

declare(strict_types=1);

/**
 * Template function live_encoding(): how the socket's frames travel (json or msgpack), as config/realtime.php sets it.
 * A layout prints it for the page, so the page speaks the one encoding the server speaks and never guesses.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Twig;

use PHPdot\Container\Attribute\Singleton;
use PHPdot\Realtime\Config\RealtimeConfig;
use Twig\Extension\AbstractExtension;
use Twig\TwigFunction;

#[Singleton]
final class LiveEncodingExtension extends AbstractExtension
{
    public function __construct(
        private readonly RealtimeConfig $realtime,
    ) {}

    /**
     * @return list<TwigFunction>
     */
    public function getFunctions(): array
    {
        return [
            new TwigFunction('live_encoding', fn(): string => $this->realtime->encoding),
        ];
    }
}
