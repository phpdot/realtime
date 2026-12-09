# phpdot/realtime

A real-time WebSocket engine for PHPdot — **rooms, channels, presence, and broadcast** over plain JSON
frames, with a Socket.IO-style `Hub`/`Socket` API and an explicit-targeting broadcast operator. It is
transport-agnostic: it reaches clients only through `PHPdot\Contracts\Server\ConnectionSenderInterface`,
so it never names a concrete server. A pluggable adapter backs membership and presence — a
`Swoole\Table` for a single node, or Redis for a multi-node cluster.

## Table of Contents

- [Requirements](#requirements)
- [Installation](#installation)
- [Usage](#usage)
- [Architecture](#architecture)
- [Testing](#testing)
- [License](#license)

## Requirements

| Requirement | Constraint |
|---|---|
| PHP | `>= 8.5` |
| `ext-swoole` | `>= 6.2` |
| `phpdot/contracts` | `^0.7` |
| `psr/container` | `^2.0` |
| `psr/http-message` | `^2.0` |

## Installation

```bash
composer require phpdot/realtime
```

## Usage

With `phpdot/package`, `phpdot/server` and `phpdot/redis` installed there is nothing to wire: the
package's `di.php` builds the Redis adapter, the relay subscriber, the cluster maintenance and the
`Hub`, and its server listeners start the relay, the maintenance, the socket heartbeat and the
standing check. The application sets one file:

```php
// config/realtime.php
return ['prefix' => 'chat:rt'];
```

and adds `vendor/phpdot/realtime/src/Bridge` to the directories the server's listeners are
discovered in.

- **The node id** is the server's cluster identity (`ServerConfig::$nodeId`, or `hostname:port`)
  followed by the server's `BootId`. Every worker of one start must be the same node, so the
  application binds the `BootId` **instance** before the workers fork, as phpdot/server
  describes.
- **A process that holds no sockets** — a console command, a queue worker — gets the same
  `Hub` and can only publish: every worker then delivers to its own sockets. It never registers
  as a node and never subscribes to the relay. A worker is told it is one when it starts
  (`Bridge\WorkerSockets`), and from then on reaches its sockets through the server.
- **To change any of it**, bind the same id in the application: its definitions load after the
  package's. A single-node application binds `Adapter::class` to a `TableAdapter`, created
  before the fork because `Swoole\Table` is shared memory only then:

```php
Adapter::class => singleton(fn ($c) => new TableAdapter($c->get(ProcessSender::class))),
```

Standalone, the two seams are the `Adapter` and a `ConnectionSenderInterface`:

```php
$hub = new Hub(new TableAdapter($sender), $sender);
```

The `Hub` is the `io`: it owns the fd → `Socket` map, `onConnection`, `everyone`, `to`/`except`/`direct`,
`room()`, and the transport lifecycle (`handleOpen` / `handleMessage` / `handleClose`). Each `Socket`
exposes the per-connection API (`emit`, `broadcast`, `join`/`leave`, `on`, `disconnect`), and
`RoomFacade` answers presence queries (`members()`, `count()`).

### Rooms and who a broadcast reaches

```php
use PHPdot\Realtime\Room;

$hub->to(Room::of('u', $userId))->emit('row.changed', $row);
$hub->to(...$rooms)->except($fd)->emit('typing', $who);
$hub->everyone()->emit('maintenance', $notice);
```

- `Room::of()` joins its parts with colons and refuses a part that is empty or holds a colon or
  whitespace, so a value placed in a room name can never spell another room.
- **A broadcast that names no room throws `EmptyAudienceException`.** Reaching everyone is
  asked for by name, with `everyone()`; an empty list of rooms is never read as "all".
  That holds after `everyone()` and for `$socket->broadcast()` too: once `to()` is called, an
  empty list is refused.

### Telling a page a row changed

```php
use PHPdot\Realtime\RowFrame;

$hub->to(Room::of('u', $userId))->emit(
    RowFrame::EVENT,                                        // 'row.changed'
    new RowFrame('posts', 'update', $post->id, $post->modified_at, $post),
);
```

One shape for every row a page keeps: `collection`, `action` (`insert`, `update`, `delete`),
`id`, `modified_at`, and `row` (null for a delete). `modified_at` is the row's own stamp, set by
the database, never a time PHP made; for a hard delete it is the last one the row had. Frames
can arrive out of order; the page ignores one whose `modified_at` is older than what it already
holds for that id.

### Presence

```php
$socket->presence(['member' => $memberId, 'away' => false]);   // what others may see
$socket->join(Room::of('posts', $postId));                     // seen here
$socket->subscribe(Room::of('u', $userId));                    // only listening
$socket->presence(['away' => true]);                           // merged, and the rooms are told
```

Nothing is shown unless the application says so: presence is an array it fills, with no required
key, and it is separate from the socket's identity and tags. It is kept once, on the connection —
a room records only who is in it — so an update is what every room reads from then on.

| The room hears | When | Data |
|---|---|---|
| `presence:here` | sent to the socket that joins | `{members: [presence, …], room}` |
| `presence:joined` | a socket joins | `{presence, fd, room}` |
| `presence:updated` | a socket seen in the room changes what it shows | `{presence, fd, room}` |
| `presence:left` | it leaves, closes, or its node dies | `{presence, fd, room}` |

`$hub->room($name)->members()` reads who is in a room, across nodes, with what each shows now.
`TableAdapter` keeps `presenceBytes` (1024) per connection and refuses more.

### Closing sockets later: tags

```php
$socket->tag('session', $sessionId);                     // when the socket opens
$hub->closeTagged('session', $sessionId, 4401, 'signed out');   // sign-out, on every node
$hub->closeTagged('guest', $room);                       // a room stops admitting guests
```

A tag is kept only as the sha256 of `kind|value`: the value — a session id — is never stored,
never names a key, and never travels on the relay. A socket may carry several tags; they are
separate from anything other sockets can see about it. `TableAdapter` keeps them on the
connection's row (`tagsBytes`, 1024 by default — fifteen tags) and refuses one more rather than
lose them; `RedisAdapter` keeps them in each worker's memory and relays the close.

### Taking sockets out of a room

```php
$hub->evict(Room::of('posts', $postId));                       // the post is gone: everyone leaves
$hub->evict(Room::of('notes', $noteId), 'user', $userId);      // one person lost access
```

The sockets stay open; they are only out of the room, on every node, at once. When only tagged
sockets leave, the rest of the room hears `presence:left` for each that was seen there.

### Silent sockets

A laptop asleep or a dropped network leaves a half-open connection. With `phpdot/server`,
`Bridge\SocketHeartbeat` runs in every worker with no code in the host: every
`heartbeatSeconds` it pings the worker's sockets and closes those silent for
`silentAfterSeconds` (code 1001).

```php
// config/realtime.php
return ['heartbeatSeconds' => 15, 'silentAfterSeconds' => 30];
```

Both values are the defaults. Add `vendor/phpdot/realtime/src/Bridge` to the directories the
server's listeners are discovered in.

### Sessions that ended on their own

A sign-out closes its sockets at once with a tag. For what nothing announces — a session that
expired, an account disabled elsewhere — bind `PHPdot\Contracts\Realtime\SocketStandingInterface`
and `Bridge\SocketStandingCheck` asks it every `standingSeconds` (30), once per worker with every
identity together, and closes the sockets of the ids it returns with code 4401:

```php
final readonly class SessionsStanding implements SocketStandingInterface
{
    public function revoked(array $identities): array
    {
        // one query for all of them; return the ids no longer allowed
    }
}
```

With nothing bound the check never runs. A round that throws closes nobody and is logged as
`realtime.standing_failed` when a tracer is bound.

### Single node vs cluster

`TableAdapter` coordinates rooms and presence across the workers of one instance through a `Swoole\Table`.
For several instances behind a load balancer, bind `RedisAdapter` instead: every node shares membership
through Redis and relays broadcasts over pub/sub. `RedisSubscriber` runs the blocking SUBSCRIBE loop on a
dedicated connection, and `Maintenance\ClusterMaintenance` heartbeats each node and reaps the membership
of dead peers so leaked rooms and presence are reclaimed automatically.

## Architecture

Application and transport callbacks drive the `Hub`, which resolves `Socket`s and fans events out through
the `Adapter`. The adapter is the only thing that touches storage — a `Swoole\Table` (single node) or
Redis (cluster) — and the `Hub` pushes frames to clients solely through `ConnectionSenderInterface`, so
the engine never depends on a concrete server.

```mermaid
graph TD
    APP["Application + transport callbacks<br/><br/>onConnection / handleOpen / handleMessage / handleClose"]
    HUB["Hub (io)<br/><br/>fd → Socket map, emit, to/except/direct, room()"]
    SOCKET["Socket + BroadcastOperator + RoomFacade<br/><br/>per-connection API, explicit targeting, presence"]
    ADAPTER["Contract Adapter<br/><br/>TableAdapter (single node) / RedisAdapter (cluster)"]
    SENDER["Contracts Server ConnectionSenderInterface<br/><br/>the only path to a client — no concrete server"]

    APP --> HUB
    HUB --> SOCKET
    HUB --> ADAPTER
    HUB --> SENDER
    ADAPTER --> SENDER
```

## Testing

```bash
composer install
composer test        # PHPUnit
composer analyse     # PHPStan, level max + strict rules
composer cs-check    # PHP-CS-Fixer
composer check       # All three
```

## License

MIT.

**This repository is a read-only mirror**, generated by CI from
[phpdot/monorepo](https://github.com/phpdot/monorepo). [Pull requests](https://github.com/phpdot/monorepo/pulls)
and [issues](https://github.com/phpdot/monorepo/issues) belong in the monorepo.
