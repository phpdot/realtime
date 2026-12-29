<?php

declare(strict_types=1);

/**
 * The safety net for sessions that ended on their own: every so often the worker asks, in one
 * batch, which of its sockets' identities no longer stand, and closes those.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit\Bridge;

use PHPdot\Contracts\Logs\TracerInterface;
use PHPdot\Contracts\Realtime\SocketIdentity;
use PHPdot\Contracts\Realtime\SocketStandingInterface;
use PHPdot\Realtime\Adapter\TableAdapter;
use PHPdot\Realtime\Bridge\SocketStandingCheck;
use PHPdot\Realtime\Config\RealtimeConfig;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\Tests\Support\FakeContainer;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPdot\Realtime\Tests\Support\FakeStanding;
use PHPdot\Realtime\Tests\Support\RecordingTracer;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\ServerRequestInterface;
use Swoole\Coroutine;

use function Swoole\Coroutine\run;

final class SocketStandingCheckTest extends TestCase
{
    private FakeSender $sender;

    private Hub $hub;

    private FakeStanding $standing;

    private RecordingTracer $tracer;

    protected function setUp(): void
    {
        $this->sender = new FakeSender();
        $this->hub = new Hub(new TableAdapter($this->sender, 64, 64, maxDepartures: 64), $this->sender);
        $this->standing = new FakeStanding();
        $this->tracer = new RecordingTracer();
    }

    #[Test]
    public function theSocketsOfARevokedIdentityAreClosedAsSignedOut(): void
    {
        $this->open(1, new SocketIdentity('u1', ['session' => 's1']));
        $this->open(2, new SocketIdentity('u1', ['session' => 's1']));
        $this->open(3, new SocketIdentity('u2'));
        $this->standing->revoked = [new SocketIdentity('u1', ['session' => 's1'])];

        self::assertSame(2, $this->check()->beat());

        self::assertSame(
            [['fd' => 1, 'code' => 4401, 'reason' => 'standing ended'], ['fd' => 2, 'code' => 4401, 'reason' => 'standing ended']],
            $this->sender->disconnected,
        );
    }

    #[Test]
    public function signingOutOnOneDeviceLeavesTheSameUsersOtherDeviceOpen(): void
    {
        $this->open(1, new SocketIdentity('u1', ['session' => 'phone']));
        $this->open(2, new SocketIdentity('u1', ['session' => 'laptop']));
        $this->standing->revoked = [new SocketIdentity('u1', ['session' => 'phone'])];

        self::assertSame(1, $this->check()->beat());
        self::assertSame([1], array_column($this->sender->disconnected, 'fd'));
    }

    #[Test]
    public function anAnswerRebuiltWithItsAttributesInAnotherOrderStillClosesItsSockets(): void
    {
        $this->open(1, new SocketIdentity('u1', ['session' => 's1', 'locale' => 'en']));
        $this->open(2, new SocketIdentity('u1', ['session' => 's2', 'locale' => 'en']));
        $this->standing->revoked = [new SocketIdentity('u1', ['locale' => 'en', 'session' => 's1'])];
        $this->standing->rebuilds = true;

        self::assertSame(1, $this->check()->beat());
        self::assertSame([1], array_column($this->sender->disconnected, 'fd'));
    }

    #[Test]
    public function aSocketWhoseAttributesCannotBeWrittenIsLeftOutAlone(): void
    {
        $this->open(1, new SocketIdentity('u1', ['session' => 's1', 'weight' => INF]));
        $this->open(2, new SocketIdentity('u2', ['session' => 's2']));
        $this->standing->revoked = [new SocketIdentity('u2', ['session' => 's2'])];

        self::assertSame(1, $this->check()->beat());
        self::assertSame([2], array_column($this->sender->disconnected, 'fd'));
        self::assertSame(['u2'], array_map(static fn(SocketIdentity $asked): string => $asked->id, $this->standing->asked[0] ?? []), 'the other socket is still asked about');
    }

    #[Test]
    public function everyIdentityIsAskedAboutInOneBatchAndOnlyOnce(): void
    {
        $first = new SocketIdentity('u1', ['session' => 's1']);
        $this->open(1, $first);
        $this->open(2, $first);
        $this->open(3, new SocketIdentity('u1', ['session' => 's2']));
        $this->open(4, new SocketIdentity('u2'));

        $this->check()->beat();

        self::assertCount(1, $this->standing->asked);
        self::assertEquals(
            [new SocketIdentity('u1', ['session' => 's1']), new SocketIdentity('u1', ['session' => 's2']), new SocketIdentity('u2')],
            $this->standing->asked[0],
        );
    }

    #[Test]
    public function socketsNobodyIdentifiedAreLeftAloneAndNotAskedAbout(): void
    {
        $this->open(1, null);
        $this->open(2, new SocketIdentity(''));
        $this->standing->revoked = [new SocketIdentity('')];

        self::assertSame(0, $this->check()->beat());

        self::assertSame([], $this->standing->asked);
        self::assertSame([], $this->sender->disconnected);
    }

    #[Test]
    public function aCheckThatFailsClosesNobodyAndIsLogged(): void
    {
        $this->open(1, new SocketIdentity('u1'));
        $this->standing->broken = true;

        self::assertSame(0, $this->check()->beat());

        self::assertSame([], $this->sender->disconnected);
        self::assertSame(['realtime.standing_failed'], array_column($this->tracer->logs, 'message'));
        self::assertSame('realtime', $this->tracer->logs[0]['channel']);
    }

    #[Test]
    public function anAnswerNamingAnIdentityNobodyHasClosesNothing(): void
    {
        $this->open(1, new SocketIdentity('u1'));
        $this->standing->revoked = [new SocketIdentity('u9')];

        self::assertSame(0, $this->check()->beat());
        self::assertSame([], $this->sender->disconnected);
    }

    #[Test]
    public function withNothingBoundTheCheckNeverRuns(): void
    {
        $this->open(1, new SocketIdentity('u1'));
        $check = new SocketStandingCheck($this->hub, new RealtimeConfig(standingSeconds: 1), new FakeContainer());

        self::assertFalse($check->required());
        self::assertSame(0, $check->beat());

        run(static function () use ($check): void {
            $check->start();
            Coroutine::sleep(0.01);
            $check->halt();
        });

        self::assertSame([], $this->sender->disconnected);

        self::assertFalse(new SocketStandingCheck($this->hub, new RealtimeConfig(), null)->required());
    }

    #[Test]
    public function onceStartedItChecksOnItsOwnUntilHalted(): void
    {
        $this->open(1, new SocketIdentity('u1'));
        $this->standing->revoked = [new SocketIdentity('u1')];
        $check = $this->check(new RealtimeConfig(standingSeconds: 1));

        run(function () use ($check): void {
            $check->start();
            Coroutine::sleep(1.1);
            $check->halt();
            $asked = count($this->standing->asked);
            Coroutine::sleep(1.1);

            self::assertSame($asked, count($this->standing->asked));
        });

        self::assertSame([1], array_column($this->sender->disconnected, 'fd'));
    }

    private function check(RealtimeConfig $config = new RealtimeConfig()): SocketStandingCheck
    {
        return new SocketStandingCheck($this->hub, $config, new FakeContainer([
            SocketStandingInterface::class => $this->standing,
            TracerInterface::class => $this->tracer,
        ]));
    }

    private function open(int $fd, SocketIdentity|null $identity): void
    {
        $this->hub->handleOpen($fd, self::createStub(ServerRequestInterface::class));

        if ($identity !== null) {
            $this->hub->socket($fd)?->identify($identity);
        }
    }
}
