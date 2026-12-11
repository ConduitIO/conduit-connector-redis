# Conduit Connector Redis

### General

The Redis connector is one of [Conduit](https://github.com/ConduitIO/conduit) custom plugins. It provides both, a source
and a destination Redis connectors.

### How to build it

Run `make`.

### Testing

The acceptance suite and the integration tests run against a real Redis
server (`redis:7`), not an in-memory fake. Start one with Docker and run the
tests:

```sh
make up     # redis:7 on localhost:6379 (test/docker-compose.yml)
make test   # REDIS_ADDR defaults to localhost:6379, REDIS_CONTAINER to the compose container
make down
```

Tests that need Redis fail when `REDIS_ADDR` is not set; the tests that
restart the server also need `REDIS_CONTAINER` (its Docker container). Set
`REDIS_SKIP_REAL=1` to skip them explicitly. Unit tests that only need a
protocol-level stand-in still use `miniredis`.

`REDIS_TEST_IMAGE` selects the image of the servers the tests start themselves (a
primary and a replica, a standalone server to kill); it defaults to `redis:7`. The
`compat` workflow sets it to Valkey.

## Compatible systems

A system is listed as compatible only when a CI job runs this connector's
integration suite against it (`.github/workflows/build.yml`, and `compat.yml`
for the rest; images pinned by digest where the job is in `compat.yml`). Nothing
here is claimed from a vendor's documentation. The stream destination needs
`WAITAOF` (Redis 7.2 and later) to confirm a write reached disk, and the stream
source reads the replication ID (`INFO replication`, `master_replid`); a server
without `WAITAOF` is refused at Open with `REDIS_AOF_OFF`, never acknowledged
from memory.

| System | Version tested | Result | Caveats |
| --- | --- | --- | --- |
| Redis | 7 (`redis:7`) | Pass (`build` job, every PR) | The reference. |
| Valkey | 8.1.13 | Pass (`compat (valkey)`): the whole suite, including the tests that start their own primary and replica for failover and kill -9 | One skipped test, the Dragonfly refusal below, which needs a server without `WAITAOF`. `WAITAOF` and `master_replid` both work. |
| Dragonfly | v2.1.0 (`df-v2.1`) | **Not supported: the stream destination refuses it** | No `WAITAOF` (`unknown command`), so `compat (dragonfly refused)` proves that Open fails with `REDIS_AOF_OFF` on a real server and nothing is written. The rest of the suite cannot run on it as designed: the test harness turns the append-only file on with `CONFIG SET appendonly`, which Dragonfly does not implement. Pub/sub mode and the stream source were not exercised against it and are not claimed. `stream.acceptUnsyncedWrites` overrides the refusal and is not a supported configuration. |

## Redis Source

The redis connector watches for new data being added in a *single* redis key supplied in `redis.key`. 
Currently, the connector supports two type of Redis Data structures(DS): `pubsub` & `stream`.
To decide which type of DS the redis key holds, the `mode` setting is used. 
The connector by default starts in `pubsub` mode and subscribes to the channel provided in `redis.key` settings using `SUBSCRIBE <redis.key>`
To start stream iterator pass `stream` as mode value.

**Q. Why can't we use `TYPE <key>` command to decide which iterator to start?**
A. There are 2 reasons for that:
- The pubsub channel names can conflict with existing keys of other DS types. 
For ex: there can be an existing key named `mystream` which holds stream DS and still the same name can be used as channel name
- `TYPE` command on channel name returns `none`


### Mode: pubsub

**Pub/sub mode is at-most-once: it loses messages, and the connector refuses to start in it unless
`pubsub.allowMessageLoss: true` is set** (error `REDIS_PUBSUB_LOSS_NOT_ACCEPTED`).
Redis delivers a pub/sub message only to the clients subscribed when it is
published. Messages published while the source is stopped, restarting,
reconnecting or disconnected by Redis for being slow
(`client-output-buffer-limit pubsub`) never reach it, messages it received but
had not handed to Conduit are lost if it crashes, and a message the destination
publishes while nobody is subscribed is dropped by Redis. Use `mode: stream`
for at-least-once delivery. `mode` defaults to `pubsub`, so set it explicitly.
This is a breaking change for existing pub/sub pipelines; the migration steps
and release plan (v0.4.0) are in [CHANGELOG.md](CHANGELOG.md).

In this mode the source subscribes to the channel provided in `redis.key` setting, during configuration, and starts listening for new messages published on the channel.
The listener will stop only when the pipeline is paused or any error is encountered.
**NOTE:** The connector doesn't support pattern based channel subscription, it only subscribes to a single channel using `SUBSCRIBE <key>`
Whenever a new message is received, a new sdk.Record is created with received message as `payload`. The resulting sdk.Record has the following format:
```json
{
  "operation": "create",
  "metadata": {
    "type": "message",
    "channel": "<channel>",
    "opencdc.createdAt": "<current_time in RFC3339 format>"
  },
  "position": "<channel>_<current_ns_timestamp>",
  "key": "<channel>",
  "payload": {
    "before": null,
    "after": "<message received from channel>"
  }
}
```
Where `position` value is an arbitrary position to satisfy the conduit server and same value is used in `key` to uniquely identify the messages

**Note:** The ([subscription messages](https://redis.io/docs/manual/pubsub/)) sent to the channel are not sent back to server, it is only logged as a trace level log.
Subscription messages are the messages confirming the successful subscription to the channel. 

### Mode: stream

While starting the iterator, the connector first checks the type of the key, the valid redis key is of type `none` (key doesn't exist) or `stream`,
Only then the iterator is initialized.
A key of any other type stops the source at `Open` with `REDIS_KEY_WRONG_TYPE` (parameter `redis.key`); point `redis.key` at a stream or an unused key name.
The stream iterator starts polling for new data every `pollingPeriod`. The new data slice is then inserted into a buffer that is checked on each Read request.
The resulting sdk.Record has the following format:
```json
{
  "metadata": {
    "key": "<key>",
    "opencdc.createdAt": "<time from message id>"
  },
  "position": "<stream_msg_id>",
  "key": "<key>",
  "payload": {
    "before": null,
    "after": "<JSON of key-val pair from stream>"
  }
}
```

#### Entries the payload cannot hold

The record's payload is a JSON object of the entry's fields and values. An
entry that a JSON object cannot hold unchanged stops the source with
`REDIS_ENTRY_UNREPRESENTABLE`: a field name that appears twice in the entry
(`XADD` keeps both), or a field name or value that is not valid UTF-8 (binary
data). Set `stream.allowLossyValues: true` to produce the record anyway, with a
warning: the last value of a repeated field wins and invalid bytes become
U+FFFD. Producers that store binary data should encode it (for example as
base64).

#### Entries removed before they were read

The source never skips stream entries silently. Each poll reads the stream's
metadata (`XINFO STREAM`) and the next entries (`XREAD`) in one `MULTI`/`EXEC`
and stops with a coded error when entries after the position were removed
before the source read them:

* `REDIS_STREAM_GAP`: an unread entry was deleted with `XDEL`, or the stream
  was trimmed (`XTRIM`, `XADD ... MAXLEN`/`MINID`) past entries the source had
  not read yet. The message says how many.
* `REDIS_STREAM_GAP_UNVERIFIABLE`: the entry at the position was trimmed and
  the source cannot tell whether unread entries went with it. This happens
  after a restart, until the source has read to the end of the stream once,
  and always on Redis before 7.0, which does not report `entries-added` and
  `max-deleted-entry-id`.

Trimming entries the source has already read is normal and does not stop it.
To skip removed entries and continue, set `stream.allowGap: true`: the source
logs the same code as a warning and continues from the oldest entry still in
the stream. The skipped entries are never delivered. A new pipeline (no
position) starts at the oldest entry that exists and is not checked against
entries removed before it started.

`REDIS_POSITION_INVALID`: the saved position is not a stream entry ID (for
example a position written in pubsub mode).

#### Stream deleted, evicted, recreated or rewound

The source also stops when the stream behind its position is gone or is not
the stream the position was read from. Entries it had not read are gone, and
reading after the old position in a new stream would skip that stream's
entries up to the position:

* `REDIS_STREAM_MISSING`: the key does not exist although the source has read
  from it: deleted (`DEL`), evicted (`maxmemory-policy allkeys-*`), or lost in a
  restart without persistence or a failover.
* `REDIS_STREAM_RESET`: the stream was replaced: its last generated ID is
  before the position, its `entries-added` counter went down, or the entry at
  the position is gone while older entries are still there and it was not
  deleted with `XDEL`, or the stream's oldest entry is after the position but
  the stream holds more entries than it gained since the source read the
  position (or nothing was ever removed from it): it was deleted and recreated
  with IDs above the position. This is what a recreated stream, a restore from
  an older snapshot, or a failover to a replica that had not received the last
  entries look like. `stream.allowGap` does not waive it.

To continue anyway, set `stream.allowReset: true`: the source logs the code as
a warning, waits for the stream if it is missing, and reads the new stream from
its first entry. Run Redis with persistence (AOF) and replicas that are in
sync (`min-replicas-to-write`) to make these cases rare; the source cannot
recover entries Redis itself lost.

#### Failover

A replica that is promoted keeps only what the old primary replicated to it, and
its stream is a consistent prefix of the primary's, so the stream alone cannot
show what is missing. The source therefore reads the server's replication ID
(`INFO replication`, `master_replid`) in the same transaction as each read, and
every record position carries it: `<ms>-<seq>@<master_replid>`. It stops with:

* `REDIS_STREAM_FAILOVER`: the replication ID changed and the new one continues
  the old one (`master_replid2`), or the server is now a replica
  (`role:slave`) under a different replication ID.
* `REDIS_STREAM_FAILOVER_UNVERIFIABLE`: the replication ID changed and links to
  nothing the position records, or the server does not report one. This is what
  a standalone server looks like after a crash restart from an RDB older than
  the position (new `master_replid`, empty `master_replid2`, role master), and
  what a second failover looks like (the `master_replid2` link reaches back only
  one promotion). In both, entries written after the last snapshot or sync are
  gone and neither the stream nor its counters show it, so the source stops.
  **Every restart of a standalone server that changes `master_replid` stops the
  source until `stream.allowFailover` is set.** A restart of a server that has
  a replica attached keeps the link and is reported as
  `REDIS_STREAM_FAILOVER`.

Set `stream.allowFailover: true` to continue on the new server, with a
warning; entries the previous server had not replicated are lost. 
**Upgrading from v0.3.x.** A position written before v0.4.0 is a plain entry ID
and names no replication history, so the source cannot tell whether the server
lost entries since it was acked (a restart from an older snapshot, a failover to
a replica that was behind). Reproduced on redis 7.4: position `5-0` resumed after
a restart from a snapshot taken before `6-0` and `7-0`, read `100-0`, and the two
entries were never delivered. So the first poll from such a position stops with
`REDIS_STREAM_POSITION_UNVERIFIED`. Check that no restart from an older snapshot
or failover to a lagging replica happened since the last ack, then set
`stream.acceptUnverifiedUpgrade: true` for one run: it resumes with a warning,
and every position the source emits afterwards carries the replication ID and is
checked. The opt-in has no effect on a position that carries the ID and waives
no other check (`stream.allowFailover` does not waive it either).

**Downgrade is not supported.** v0.3.x cannot read the new positions
(`<ms>-<seq>@<replication id>`), and it does not reliably refuse them: against
a real server v0.3.1 refused the position in 19 of 40 runs and in 21 returned an
empty record with no error, which, once acknowledged, restarts the source at
`0-0`. Never give a v0.4 position to v0.3.0 or v0.3.1. There is no safe way
back: Conduit has no command that sets a source position, so it can keep the
stored v0.4.0 position, which v0.3.x may turn into an empty record and a replay
from `0-0`, or delete it, which replays from `0-0` at once. If you must run
v0.3.x anyway, expect the whole stream to be replayed to the destination, and
make sure the destination tolerates duplicates before you start.

#### Position Handling

The connector goes through two modes.

* Pub/Sub mode: The pub/sub channels work in a fire and forget manner, so there is no scope of retrieving the message once lost.
So no position handling is required for pub-sub mode. 

* Stream mode: In stream mode, we iterate over the messages added in the stream using the message id as position. The message id of 
last successfully read message is used as the offset id for the subsequent XREAD requests.

### Record Keys

* Pub/Sub mode: The redis channel name is used as the record key

* Stream mode: The redis key name is used as the record key 


### Configuration

The config passed to `Configure` can contain the following fields.

| name             | description                                                                           | required | example            |
|------------------|---------------------------------------------------------------------------------------|----------|--------------------|
| `redis.key`      | the redis key to iterate over/subscribe(pattern subscription not supported)           | yes      | "mystream"         |
| `redis.host`     | Redis Host. default is "localhost"                                                    | no       | "localhost"        |
| `redis.port`     | Redis Port. default is "6379"                                                         | no       | "6379"             |
| `redis.database` | the redis database to use. default is "0"                                             | no       | "0"                |
| `redis.username` | the username to use for redis connection                                              | no       | "sample_user"      |
| `redis.password` | the password to use for redis connection                                              | no       | "sample_password"  |
| `mode`           | the mode of running the connector. default is pubsub                                  | no       | "pubsub", "stream" |
| `pollingPeriod`  | polling period for the CDC mode, formatted as a time.Duration string. default is "1s" | no       | "2s", "500ms"      |
| `stream.allowGap` | continue, with a warning, past stream entries removed before they were read (see above). default is false | no | "true" |
| `stream.acceptUnsyncedWrites` | acknowledge stream entries from memory, without `WAITAOF` (mode stream destination). Off by default: without it Open fails with `REDIS_AOF_OFF` on a server with `appendonly no` or Redis before 7.2 | false | `true` |
| `stream.syncTimeout` | longest wait for the server to sync a batch to the append-only file (mode stream destination); past it the batch is not acknowledged (`REDIS_AOF_NOT_SYNCED`). Default 5s, at least 1ms (0 would block forever) | false | `5s` |
| `stream.acceptUnverifiedUpgrade` | resume once from a position written before v0.4.0 (no replication ID) that cannot be checked, with a warning (`REDIS_STREAM_POSITION_UNVERIFIED`); no effect on a position that has the ID | false | `true` |
| `stream.allowFailover` | continue, with a warning, after a failover to a promoted replica, when the replication ID changed and cannot be linked to the position, or when the server reports no replication ID (see Failover). default is false | no | "true" |
| `stream.allowReset` | read the stream from its first entry, with a warning, when it was deleted, evicted, recreated or rewound (see above). default is false | no | "true" |
| `stream.allowLossyValues` | produce a record, with a warning, for an entry with a repeated field name or non-UTF-8 bytes (see above). default is false | no | "true" |
| `pubsub.allowMessageLoss` | must be `true` to run in `pubsub` mode, which loses messages (see above). default is false | in pubsub mode | "true" |

### Known Limitations

* If a PUB/SUB message is lost due to system crash, it can not be retrieved back. Also, the messages published during the down-time will not be received.
* The connector doesn't support pattern/multiple channel subscription, it only subscribes to a single channel.
* The connector doesn't support multiple stream keys iteration, it only iterates over a single stream key.

### Planned for next phase
* Support pattern/multiple channel subscription
* Support multiple stream DS keys

## Redis Destination

The Redis Destination Connector connects to a PUB/SUB channel or Redis stream key with the provided configurations, using the required
`key`, `mode` and other provided optional configs. Then will call `Configure` to parse the
configurations, If parsing was not successful, then an error will occur. After that, the `Open` method is called to
validate the key type. In case of Stream mode, the key should be either of type `none`(key doesn't exist) or `stream`.
In case of Pub/Sub mode there is no validation on channel type, as the channel name can coincide with existing keys of having different type. 

In stream mode `Open` refuses two more things, each with a coded error:

* `REDIS_KEY_WRONG_TYPE` (parameter `redis.key`): the key exists and is not a stream. Point `redis.key` at a stream or an
  unused key name.
* `REDIS_DESTINATION_IS_REPLICA` (parameter `redis.host`): the server reports `role:slave`. A replica rejects writes
  (`READONLY`), and entries written to one that is promoted later are not the primary's. Point `redis.host` and
  `redis.port` at the primary. Before v0.4.0 every write failed with `READONLY` instead.

### Writer

The Redis destination implements Write function, whenever a new messages are received, it is pushed to redis key.

In stream mode the payload must be a JSON object; each field becomes a field of
the stream entry (`XADD <key> * field value ...`), in the payload's order, and
each value is written exactly as it is in the payload:

* a string is written as the string;
* a number or a boolean is written as its JSON text (`12345678901234567890`,
  `1e3`, `true`), never reformatted;
* an object, an array or `null` is refused with `REDIS_VALUE_UNSUPPORTED`, unless
  `stream.writeNestedAsJSON: true` is set: then it is written as its compact
  JSON text (`{"a":1}`, `null`), which a reader cannot tell apart from a string
  with the same content.

A payload that is not valid UTF-8, has the same field twice, or a `\u` escape
that is not valid Unicode is also refused with `REDIS_VALUE_UNSUPPORTED`, and so
is a record without a payload (a delete). See [CHANGELOG.md](CHANGELOG.md) for the v0.4.0 migration notes. Earlier versions changed these values
silently: numbers were reformatted (`12345678901234567890` became
`1.2345678901234567e+19`, `10000000` became `1e+07`), booleans became `1`/`0`,
objects became Go's `map[a:1]`, `null` became an empty string, duplicate fields
kept the last value and invalid bytes became U+FFFD.

### Durability and throughput

Redis acknowledges `XADD` from memory. The destination therefore calls `WAITAOF 1 0` once per batch and acknowledges
the batch only after the server reports it synced to the append-only file (see `stream.acceptUnsyncedWrites` and
`stream.syncTimeout`). What one wait costs depends on `appendfsync`:

* `everysec` (Redis's default for an AOF): `WAITAOF` returns at the next once-a-second fsync, so **one batch is
  acknowledged per second**. Throughput is the batch size per second.
* `always`: the server fsyncs on every write, `WAITAOF` returns at once, but every `XADD` pays an fsync. Throughput is
  bound by the per-record `XADD`, and the batch size hardly matters.

So with no batching (the SDK's own default, `sdk.batch.size: 0`) one record is acknowledged per second under
`everysec`. The destination's defaults are therefore `sdk.batch.size: 10000` and `sdk.batch.delay: 100ms`, so one wait
covers many records. Set `sdk.batch.size: 0` to turn batching off.

Measured with benchi (`benchmarks/redis-destination`: Conduit v0.22.2, generator source, `redis:7`, `appendonly yes`,
ground truth read from Redis with `XLEN`, 60 s windows, 5 rounds with the conditions alternated, one warm-up run
discarded, an A/A control, Docker Desktop on an Apple M-series laptop that other work shared: the load average is
recorded next to every run). Medians; the full table and the raw runs are in
`benchmarks/redis-destination/results/20261208_213750/`:

| appendfsync | `sdk.batch.size` | median records/s | cv |
|---|---|---|---|
| everysec | 0 (old default) | 1.0 | 1.2% |
| everysec | 1000 | 975 | 0.0% |
| everysec | **10000 (new default)** | **9,842** | 0.4% |
| everysec | 50000 | 11,727 | 4.4% |
| always | 0 (old default) | 1,861 | 11.3% |
| always | 1000 | 1,960 | 13.6% |
| always | 10000 | 1,948 | 13.6% |
| always | 50000 | 1,996 | 14.2% |

What the numbers support, and what they do not:

* Under `everysec`, batching is the difference between 1 and 9,842 records/s, and the effect is far above the noise
  (cv 0.4% to 4.4%). 10000 gets 84% of what 50000 gets, without the larger redelivery window and memory of a 50000
  batch; 50000 was not chosen for that reason, which is a judgment, not a measurement.
* Under `always`, the four batch sizes (1,861 to 1,996 records/s) are **not distinguishable**: the A/A control
  (the same condition run as two arms) differs by +13.5% at the median and each condition has a cv of 11% to 17%. The
  per-record `XADD` and its fsync are the limit there; the destination does not pipeline `XADD` yet.
* `sdk.batch.delay` was held at 100ms in every batched condition, and the generator saturated the batch size, so the
  delay did not bind and its value is **not** supported by these runs. It only matters for a slow source: a batch
  then waits up to 100ms for more records and then up to a second for the fsync under `everysec`.
* The records of a batch that were not acknowledged when it fails are redelivered, so a larger batch redelivers more
  records after a failure.

### Configuration

The config passed to `Configure` can contain the following fields.

| name             | description                                                                 | required | example            |
|------------------|-----------------------------------------------------------------------------|----------|--------------------|
| `redis.key`      | the redis key to iterate over/subscribe(pattern subscription not supported) | yes      | "mystream"         |
| `redis.host`     | Redis Host. default is "localhost"                                          | no       | "localhost"        |
| `redis.port`     | Redis Port. default is "6379"                                               | no       | "6379"             |
| `redis.database` | the redis database to use. default is "0"                                   | no       | "0"                |
| `redis.username` | the username to use for redis connection                                    | no       | "sample_user"      |
| `redis.password` | the password to use for redis connection                                    | no       | "sample_password"  |
| `mode`           | the mode of running the connector. default is pubsub                        | no       | "pubsub", "stream" |
| `sdk.batch.size` | maximum records per batch; one `WAITAOF` covers a batch. default is 10000 (0 turns batching off) | no | "10000" |
| `sdk.batch.delay` | maximum time an incomplete batch waits before it is written. default is 100ms | no | "100ms" |
| `stream.writeNestedAsJSON` | write objects, arrays and null as their JSON text instead of refusing the record (see above). default is false | no | "true" |
| `pubsub.allowMessageLoss` | must be `true` to run in `pubsub` mode: a message published while nobody is subscribed is dropped by Redis. default is false | in pubsub mode | "true" |
