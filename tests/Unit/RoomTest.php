<?php

declare(strict_types=1);

/**
 * A room name is built from parts that cannot spell another room, and a broadcast with no
 * audience is an error — never a message to everyone.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit;

use PHPdot\Realtime\Adapter\TableAdapter;
use PHPdot\Realtime\Exception\EmptyAudienceException;
use PHPdot\Realtime\Exception\InvalidRoomException;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\Room;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\ServerRequestInterface;

final class RoomTest extends TestCase
{
    private FakeSender $sender;

    private Hub $hub;

    protected function setUp(): void
    {
        $this->sender = new FakeSender();
        $this->hub = new Hub(new TableAdapter($this->sender, 64, 64, maxDepartures: 64), $this->sender);

        foreach ([1, 2] as $fd) {
            $this->hub->handleOpen($fd, self::createStub(ServerRequestInterface::class));
        }

        $this->hub->socket(1)?->subscribe('feed');
    }

    #[Test]
    public function aRoomNameIsItsPartsJoinedByColons(): void
    {
        self::assertSame('ws:w1:r:notes:n9', Room::of('ws', 'w1', 'r', 'notes', 'n9'));
        self::assertSame('u:42', Room::of('u', 42));
    }

    #[Test]
    #[DataProvider('unsafe')]
    public function aPartThatCouldSpellAnotherRoomIsRefused(string|int ...$parts): void
    {
        $this->expectException(InvalidRoomException::class);

        Room::of(...$parts);
    }

    /**
     * @return array<string, list<string|int>>
     */
    public static function unsafe(): array
    {
        return [
            'a colon inside a part' => ['u', 'a:u:b'],
            'an empty part' => ['u', ''],
            'no parts at all' => [],
            'whitespace' => ['u', "a\nb"],
            'a space' => ['u', 'a b'],
        ];
    }

    #[Test]
    public function aBroadcastToNoRoomsIsAnErrorNotAMessageToEveryone(): void
    {
        $rooms = [];

        try {
            $this->hub->to(...$rooms)->emit('secret', ['for' => 'nobody']);
            self::fail('An empty audience was broadcast to.');
        } catch (EmptyAudienceException) {
            self::assertSame([], $this->sender->eventNamesTo(1));
            self::assertSame([], $this->sender->eventNamesTo(2));
        }
    }

    #[Test]
    public function exceptAloneNamesNoAudience(): void
    {
        $this->expectException(EmptyAudienceException::class);

        $this->hub->except(1)->emit('secret');
    }

    #[Test]
    public function everyoneIsReachedOnlyWhenAskedForByName(): void
    {
        $this->hub->everyone()->emit('maintenance');
        $this->hub->everyone()->except(2)->emit('others');

        self::assertSame(['maintenance', 'others'], $this->sender->eventNamesTo(1));
        self::assertSame(['maintenance'], $this->sender->eventNamesTo(2));
    }

    #[Test]
    public function aSocketsBroadcastIsEveryoneButItself(): void
    {
        $this->hub->socket(1)?->broadcast()->emit('hello');

        self::assertSame([], $this->sender->eventNamesTo(1));
        self::assertSame(['hello'], $this->sender->eventNamesTo(2));
    }

    #[Test]
    public function aSocketsBroadcastToAnEmptyListOfRoomsIsNotEveryone(): void
    {
        $rooms = [];

        try {
            $this->hub->socket(1)?->broadcast()->to(...$rooms)->emit('secret');
            self::fail('An empty list of rooms was read as everyone.');
        } catch (EmptyAudienceException) {
            self::assertSame([], $this->sender->eventNamesTo(2));
        }
    }

    #[Test]
    public function everyoneNarrowedToAnEmptyListOfRoomsIsNotEveryone(): void
    {
        $rooms = [];

        $this->expectException(EmptyAudienceException::class);

        $this->hub->everyone()->in(...$rooms)->emit('secret');
    }

    #[Test]
    public function aRoomBroadcastStillReachesOnlyTheRoom(): void
    {
        $this->hub->to('feed')->emit('tick');

        self::assertSame(['tick'], $this->sender->eventNamesTo(1));
        self::assertSame([], $this->sender->eventNamesTo(2));
    }
}
