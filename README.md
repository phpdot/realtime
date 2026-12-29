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
| `phpdot/contracts` | `^0.8` |
| `psr/container` | `^2.0` |
| `psr/http-message` | `^2.0` |

## Installation

```bash
composer require phpdot/realtime
```

## Usage

With `phpdot/package` and `phpdot/server` installed there is nothing to wire: `RealtimeDefinitions` builds
the adapter config/realtime.php names, the `Hub` and the cluster maintenance, and the server listeners start
the relay, the maintenance, the socket heartbeat and the standing check. The application sets one file:

```php
// config/realtime.php
return [
    'prefix' => 'chat:rt',
    'adapter' => 'redis',      // table (default: one server's workers, nothing outside) | redis (every node)
    'connection' => null,      // the Redis connection the redis adapter uses; null for Redis's default
    'encoding' => 'msgpack',   // json (default: text frames) | msgpack (binary frames)
];
```

| Key | Default | Meaning |
|---|---|---|
| `adapter` | `table` | `table`: a `Swoole\Table` built in the master before the fork (`Bridge\TableBeforeFork`, on server's `ServerStarting`), shared by one server's workers. `redis`: rooms and presence in Redis, a relay subscription per worker on a dedicated connection, cluster maintenance. Any other name stops the boot; `redis` without phpdot/redis too |
| `connection` | `null` | the named Redis connection of the redis adapter |
| `clusterHeartbeatMs` | `10000` | between two liveness beats of this node |
| `clusterLivenessSeconds` | `30` | how long a node's liveness lasts before it counts as dead |
| `clusterReapMs` | `15000` | between two scans for dead nodes |
| `clusterReapLockSeconds` | `30` | how long one node holds the lock on reaping a dead node |
| `presenceLeaveSeconds` | `5` | how long a closed socket's `presence:left` waits for its person to come back to the room; `0` tells at once. See [A reload is not a departure](#a-reload-is-not-a-departure) |
| `presencePerson` | `member` | the presence key whose value says who the person is; a socket that shows none is told left at once |
| `encoding` | `json` | how frames travel between a page and the server: `json` (text frames) or `msgpack` (the same frame packed, in binary frames; needs the msgpack extension). Any other name stops the boot; `msgpack` without the extension too. The page must be told the same one |

### The frames on the line

Inside the server a frame is always the JSON of `Event::encode` (rooms, the Redis bus between nodes, the adapters).
`Wire` gives it the line's encoding at the one place frames leave a process (`Sender\ProcessSender::pushWs`), and
reads what a page sends in that encoding (`Hub::receive`). A frame sent to many sockets in a row is packed once.
MessagePack from a page is read in its portable form only, never PHP's own (which would build an object of any class
the sender names): a page sends plain values, as with JSON. It makes frames unreadable at a glance in the browser, it
is no secrecy: TLS protects the line, and the rooms and each answer's checks protect the data. Compression is the
server's (`websocketCompression`, permessage-deflate) and applies to both encodings.

With phpdot/template installed, templates get `live_encoding()` (`Twig\LiveEncodingExtension`): a layout prints it for
the page (`<html data-live-encoding="{{ live_encoding() }}">`), so the page speaks the server's encoding and never
guesses.

`Sender\ProcessSender` is the one `ConnectionSenderInterface` (`#[Binds]`): every socket write goes through it.

The bridges in `Bridge/` are `#[ServerListener]`s: phpdot/package finds them and the server
subscribes them, with nothing named by the application.

- **The node id** is the server's cluster identity (`ServerConfig::$nodeId`, or `hostname:port`)
  followed by the server's `BootId`. Every worker of one start is the same node: `BootId` is a
  singleton minted in the master before the workers fork, as phpdot/server describes.
- **A process that holds no sockets** — a console command, a queue worker — gets the same
  `Hub` and can only publish: every worker then delivers to its own sockets. It never registers
  as a node and never subscribes to the relay. A worker is told it is one when it starts
  (`Bridge\WorkerSockets`), and from then on reaches its sockets through the server.
- **To change any of it**, bind the same id in the application: its definitions load after the
  package's. Choosing between the two adapters is config, never a binding.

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
| `presence:here` | sent to the socket that joins: everyone else seen there, and whoever is [still waited for](#a-reload-is-not-a-departure) | `{members: [presence, …], room}` |
| `presence:joined` | a socket joins | `{presence, fd, room, at}` |
| `presence:updated` | a socket seen in the room changes what it shows | `{presence, fd, room, at}` |
| `presence:left` | it leaves, closes, or its node dies | `{presence, fd, room, at}` |

`at` is the moment it is told, an instant in UTC to the microsecond: of two that reach a page in another order, the later one holds.

A room of many should not hand everybody in it to each one who joins. `$socket->appear($room)` joins without `presence:here`: the
socket is seen there, and the room hears of it as of any other. Who is here is then asked for those a page names, and for no more:

```php
$here = $hub->whoIsHere(['m1' => 'member.m1', 'm2' => 'member.m2'], 'workspace.w1');
$here->people; // ['m1']: somebody is in the person's own room, or the room they are seen in still waits for them
$here->at;     // the moment before it was looked: a coming or a going told since is later
```

It is one trip to Redis, whatever their number. A socket subscribes to its person's own room before it appears, so that one who
comes back is never missing from both.

`$hub->room($name)->members()` reads who is in a room, across nodes, with what each shows now.
`TableAdapter` keeps `presenceBytes` (1024) per connection and refuses more.

#### A reload is not a departure

A reload closes the socket and opens another a moment later. Told as it happens, the room would
see the person leave and join again. So when a socket that was seen in a room closes, its
`presence:left` waits `presenceLeaveSeconds` (5). If the same person joins the room again in that
time, on any worker or node, the room is told neither: no `left` for the old socket, no `joined`
for the new one. If nobody comes back, `left` is told once the wait is over.

Whoever joins the room meanwhile will not be told of that return either, so their `presence:here`
names the person who is waited for, once, with what they last showed. If the person does not come
back, the newcomer hears `left` with everyone else.

"The same person" is what the application names: the value of the presence key `presencePerson`
(`member` by default). A socket whose presence has no such key is told left at once, as before;
so is one that leaves a room or is evicted (only a close waits).

How it holds across workers and nodes: on close, the worker records the departure in the adapter,
keyed by the room and a hash of the person (`TableAdapter`: a table shared by the workers;
`RedisAdapter`: a hash `{prefix}:leaving:{room}` with a field per person and connection, and an
expiry), with what the socket showed. A
join of the same person in that room takes one waiting departure with an atomic delete (the
table's `del()`, Redis's `HDEL`): exactly one taker wins, so a departure is cancelled once. The
worker that recorded it checks once a second (`Bridge\PresenceDepartures`) and, when the wait is
over, takes it the same way: still there means nobody came back, and the room hears `left`. A
worker that exits tells its waiting departures at once; one that dies leaves an entry that
is never taken for a return.

`RedisAdapter` keeps every waiting departure in `{prefix}:untold` too, where the reaper
(`Maintenance\ClusterMaintenance`) finds those nobody told in their time, because their worker or
node died, and tells them. It tells the rooms of a dead node's connections in the same way: each
person once, and nobody who is in the room on another connection, since they came back long before
the node counted as dead. `TableAdapter` has no reaper: a departure whose worker died is told to
nobody.

A page with a person keys what it shows by the person (the `presencePerson` value), not by `fd`:
after a reload the room is told nothing, and the person's later `updated` and `left` name the new
socket. So `left` means the person is gone from the room: when the wait is over and another socket
of theirs is still seen there (a second tab), nothing is told. If the new socket of a reload joins
before the old one has closed, there is nothing to cancel yet: the room hears `joined` again for
the same person (a page keyed by person just keeps them), and no `left`, since the person is still
there. A departure the adapter cannot keep (`TableAdapter`'s `maxDepartures`, 4096, full after a
sweep of the stale rows) is told at once.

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
$hub->evict($roomsOfAllItHeld, 'user', $userId);               // many rooms at once, one message
```

The sockets stay open; they are only out of the room, on every node, at once. When only tagged
sockets leave, the rest of the room hears `presence:left` for each that was seen there.

### Silent sockets

A laptop asleep or a dropped network leaves a half-open connection. With `phpdot/server`,
`Bridge\SocketHeartbeat` runs in every worker with no code in the host: every
`heartbeatSeconds` it pings the worker's sockets and closes those silent for
`silentAfterSeconds` (code 1001). A browser answers a ping by itself, and the answer counts:
a page that only listens keeps its socket.

```php
// config/realtime.php
return ['heartbeatSeconds' => 15, 'silentAfterSeconds' => 30];
```

Both values are the defaults.

### Sessions that ended on their own

A sign-out closes its sockets at once with a tag. For what nothing announces — a session that
expired, an account disabled elsewhere — bind `PHPdot\Contracts\Realtime\SocketStandingInterface`
and `Bridge\SocketStandingCheck` asks it every `standingSeconds` (30), once per worker with every
identity together, and closes with code 4401 the sockets of the identities it returns. It answers
identities, never bare ids: one user on two devices is two identities (their attributes differ), and
only the one whose standing ended is closed:

```php
final readonly class SessionsStanding implements SocketStandingInterface
{
    public function revoked(array $identities): array
    {
        // one query for all of them; return those of the given identities no longer allowed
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
of dead peers so leaked rooms and presence are reclaimed automatically. A node registers as it starts, so one
that ends a moment later is reclaimed like any other.

### What a worker holds

`WorkerMemoryInterface` (of `phpdot/contracts`) holds what is the same for everybody and changes seldom, from one
request to the next, and lets go of it in every worker of every server at once:

```php
$languages = $memory->get('languages', fn(): array => $this->read());   // read once by each worker
$memory->forget('languages');                                           // by whoever hears that they changed
```

It speaks on the line the broadcasts are relayed on. Redis tells nobody that a message was not heard, so a worker holds
a thing only while its own word comes back on that line, asked for every half a minute; a line that broke has everything
read again. With the table adapter, or in a command, nothing is held and every `get()` reads. Never for who asks or for
what they may do.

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
