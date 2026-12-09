<?php

declare(strict_types=1);

/**
 * What a page hears about one row: its collection, what happened, its id, when it was
 * committed, and the row itself, or null for a delete.
 *
 * The commit time lets a page ignore a change older than what it already holds for the same
 * id: frames can arrive out of order.
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime;

final readonly class RowFrame
{
    public const string EVENT = 'row.changed';

    /**
     * @param string $collection The page-side collection the row belongs to
     * @param 'insert'|'update'|'delete' $action
     * @param string $id
     * @param string $modified_at The row's own `modified_at`, the version a page compares; for a hard delete, the
     *                            last `modified_at` the row had, so any copy at or below it is dropped
     * @param array<mixed>|object|null $row The row as the page reads it; null for a delete
     */
    public function __construct(
        public string $collection,
        public string $action,
        public string $id,
        public string $modified_at,
        public array|object|null $row,
    ) {}
}
