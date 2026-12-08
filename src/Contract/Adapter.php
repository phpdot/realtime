<?php

declare(strict_types=1);

/**
 * Pluggable membership + broadcast + presence + identity store.
 *
 * Two implementations:
 * - TableAdapter: Swoole\Table (dev / single-instance, cross-worker shared memory).
 * - RedisAdapter: Redis pub/sub + HASH/SET (production / multi-instance).
 *
 * @author Omar Hamdan <omar@phpdot.com>
 * @license MIT
 */

namespace PHPdot\Realtime\Contract;

interface Adapter
{
    /**
     * Add an fd to room(s), optionally recording user identity.
     *
     * @param list<string> $rooms Room names.
     * @param array<string, mixed>|null $user User identity {id, name, ...} (for presence).
     * @param int $fd
     *
     * @return void
     */
    public function add(int $fd, array $rooms, null|array $user = null): void;

    /**
     * Remove an fd from room(s).
     *
     * @param list<string> $rooms Room names.
     * @param int $fd
     *
     * @return void
     */
    public function del(int $fd, array $rooms): void;

    /**
     * Remove an fd from ALL rooms + identity maps (disconnect cleanup).
     *
     * @param int $fd
     *
     * @return void
     */
    public function delAll(int $fd): void;

    /**
     * Broadcast a JSON frame to all fds in the target rooms, excluding exceptFds.
     *
     * @param string $jsonFrame The encoded event: {"event":"...","data":...}
     * @param list<string> $rooms Target rooms (empty = all connections).
     * @param list<int> $exceptFds Fds to exclude.
     *
     * @return void
     */
    public function broadcast(string $jsonFrame, array $rooms, array $exceptFds): void;

    /**
     * Send a JSON frame to ONE fd (direct/private message).
     *
     * @param int $fd
     * @param string $jsonFrame
     *
     * @return void
     */
    public function send(int $fd, string $jsonFrame): void;

    /**
     * List members in room(s).
     *
     * @param list<string> $rooms Room names.
     *
     * @return list<array{fd: int, user: array<mixed, mixed>|null}>
     */
    public function members(array $rooms): array;

    /**
     * Count members in room(s).
     *
     * @param list<string> $rooms Room names.
     *
     * @return int
     */
    public function count(array $rooms): int;

    /**
     * Get the user identity for an fd (null if unknown or not authenticated).
     *
     * @param int $fd
     *
     * @return array<mixed, mixed>|null
     */
    public function userOf(int $fd): null|array;

    /**
     * Get the rooms an fd belongs to.
     *
     * @param int $fd
     *
     * @return list<string>
     */
    public function roomsOf(int $fd): array;

    /**
     * Tags a connection so it can be found and closed later.
     *
     * @param int $fd
     * @param string $tag A hash from {@see \PHPdot\Realtime\Tag::of()}, never a raw value
     *
     * @throws \PHPdot\Realtime\Exception\InvalidTagException When the connection is not held or the tag cannot be kept
     *
     * @return void
     */
    public function tag(int $fd, string $tag): void;

    /**
     * The connections this process can reach that carry a tag.
     *
     * @param string $tag
     *
     * @return list<int>
     */
    public function tagged(string $tag): array;

    /**
     * Closes every connection that carries a tag, on every node.
     *
     * @param string $tag
     * @param int $code
     * @param string $reason
     *
     * @return void
     */
    public function closeTagged(string $tag, int $code, string $reason): void;
}
