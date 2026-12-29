<?php

declare(strict_types=1);

/**
 * The one message a page hears when a row changed.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Tests\Unit;

use PHPdot\Realtime\Adapter\TableAdapter;
use PHPdot\Realtime\Hub;
use PHPdot\Realtime\RowFrame;
use PHPdot\Realtime\Tests\Support\FakeSender;
use PHPUnit\Framework\Attributes\Test;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\ServerRequestInterface;

final class RowFrameTest extends TestCase
{
    #[Test]
    public function aPageHearsTheCollectionTheActionTheIdTheCommitTimeAndTheRow(): void
    {
        $sender = new FakeSender();
        $hub = new Hub(new TableAdapter($sender, 64, 64, maxDepartures: 64), $sender);
        $hub->handleOpen(1, self::createStub(ServerRequestInterface::class));
        $hub->socket(1)?->subscribe('u:7');
        $row = new class {
            public string $id = 'p1';

            public string $title = 'Hello';
        };

        $hub->to('u:7')->emit(RowFrame::EVENT, new RowFrame('posts', 'update', 'p1', '2026-12-08T10:00:00.123456Z', $row));
        $hub->to('u:7')->emit(RowFrame::EVENT, new RowFrame('posts', 'insert', 'p2', '2026-12-08T10:00:01Z', ['id' => 'p2']));
        $hub->to('u:7')->emit(RowFrame::EVENT, new RowFrame('posts', 'delete', 'p1', '2026-12-08T10:00:02Z', null));

        $heard = $sender->eventsTo(1);

        self::assertSame(['row.changed', 'row.changed', 'row.changed'], array_column($heard, 'event'));
        self::assertSame(
            [
                'collection' => 'posts',
                'action' => 'update',
                'id' => 'p1',
                'modified_at' => '2026-12-08T10:00:00.123456Z',
                'row' => ['id' => 'p1', 'title' => 'Hello'],
            ],
            $heard[0]['data'],
        );
        self::assertIsArray($heard[1]['data']);
        self::assertSame(['id' => 'p2'], $heard[1]['data']['row'] ?? null);
        self::assertSame(
            ['collection' => 'posts', 'action' => 'delete', 'id' => 'p1', 'modified_at' => '2026-12-08T10:00:02Z', 'row' => null],
            $heard[2]['data'],
        );
    }
}
