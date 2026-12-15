<?php

declare(strict_types=1);

/**
 * live_encoding() prints the encoding config/realtime.php sets, for a layout to tell the page.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit\Twig;

use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Twig\LiveEncodingExtension;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Twig\Environment;
use Twig\Loader\ArrayLoader;

final class LiveEncodingExtensionTest extends TestCase
{
    #[Test]
    public function aLayoutPrintsTheConfiguredEncoding(): void
    {
        foreach (['json', 'msgpack'] as $encoding) {
            $twig = new Environment(new ArrayLoader(['layout' => '<html data-live-encoding="{{ live_encoding() }}">']));
            $twig->addExtension(new LiveEncodingExtension(new RealtimeConfig(encoding: $encoding)));

            self::assertSame('<html data-live-encoding="' . $encoding . '">', $twig->render('layout'));
        }
    }
}
