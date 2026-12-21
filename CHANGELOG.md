# Changelog

## v0.4.1 (unreleased)

Built against conduit-connector-sdk v0.18.4. Since that release `Teardown`
cancels the context given to `Open`, waits for `Open` and every `Read` to
return, and when one does not return within 30 seconds fails with
`sdk.source.reader_not_stopped` and skips the connector's own `Teardown`. The
source had four places that waited on the server with no way out; each is now
interrupted when the pipeline stops.

- **Source, stream mode:** the `TYPE` check in `Open` and the polling round
  trip (`MULTI`/`EXEC`) use redigo's `DoContext`. They ended only when the
  server answered, so a server that accepted the connection and stopped
  answering held `Open` or `Teardown` until the SDK gave up, and then the
  connection and both goroutines were left open.
- **Source, pubsub mode:** the listener waits for messages with
  `ReceiveContext`. `Stop` used to send `UNSUBSCRIBE` and wait for the
  server's reply to wake the listener, which hung the same way.
- **Source, both modes:** a failed `Open` no longer leaves the tomb's watcher
  goroutine (stream: and a ticker) running until the pipeline ends. With the
  v0.18.4 contract that is the life of the pipeline.
- No change to what is read, acked or positioned.

## v0.4.0 (2026-12-09)

This release carries the Redis certification stack (#201 to #206), the
destination durability and batching changes (#214, #215), and a **new Go module
path**. The version is a minor bump over v0.3.1 because the connector is pre-1.0 and
this release is not a drop-in replacement: every breaking change below is a
fail-closed change, where a configuration or condition that used to lose or
rewrite data now stops with a coded error
(`[REDIS_...] message (parameter "x"). Fix: ...`). Read the table before
upgrading.

### Module path and publisher identity

The repository moved from `conduitio-labs` to `ConduitIO`. The Go module path
is now `github.com/conduitio/conduit-connector-redis` (was
`github.com/conduitio-labs/conduit-connector-redis`). The connector binary is
unaffected; anything that imports the module as a Go package must change the
import path. v0.4.0 is the first release published from
`ConduitIO/conduit-connector-redis` (workflow identity
`ConduitIO/conduit-connector-redis/.github/workflows/publish.yml@refs/tags/v0.4.0`).
v0.3.1 and earlier were published from the `conduitio-labs` identity.

### Since v0.3.1

- **Fixed: data replay after a dropped connection (#201).** In v0.3.0 and v0.3.1, when the source's connection to Redis dropped, `Next` returned an empty record with a nil error. The engine acknowledged it, the empty position became the pipeline's stored position, and on the next start the source read the stream again from `0-0`, replaying every entry the pipeline had already delivered (duplicates at the destination). It now stops with an error and resumes from the last acknowledged position. Who is affected: anyone running a stream-mode source on v0.3.0 or v0.3.1 whose Redis connection dropped, and anyone who points v0.3.x at a v0.4.0 position (restart, failover, network loss, idle timeout). What to check: compare the position stored for each pipeline with the last record you expect delivered; a position that is empty or `0-0`, or a destination holding duplicates from the start of the stream, means it happened. Upgrading fixes it going forward; it does not repair duplicates already written.
- Build: migrated to `conduit-connector-sdk` v0.12.0 to v0.18.1; acceptance tests run on a real Redis (#201).
- Acceptance suite v2 runs against a real Redis (#213).
- CI: fixed the GoReleaser release workflow (#192).
- Pub/sub mode refuses to start unless message loss is accepted explicitly (#202).
- Source fails closed when stream entries are removed before they are read (#203).
- Source fails closed when the stream behind the position is gone, replaced, restored or failed over; positions now carry the replication ID (#204). A position from v0.3.1 or earlier cannot be verified and stops with `REDIS_STREAM_POSITION_UNVERIFIED` unless `stream.acceptUnverifiedUpgrade: true` is set once (see the table).
- Destination writes stream values exactly or refuses the record (#205).
- Source stops on stream entries it cannot represent unchanged (#206).
- Destination waits for `WAITAOF` before acknowledging a stream batch (#214).
- Destination batches by default, 10000 records or 100ms, with a benchi baseline (#215).
- CI: compatible-systems jobs for Valkey 8 and Dragonfly, and a README table (#216); signed registry publish workflow pinned by SHA (#194, #207).
- Dependencies (from the `go.mod` diff between v0.3.1 and this release): `conduit-commons` v0.6.0 to v0.14.0, `conduit-connector-sdk` v0.12.0 to v0.18.1, `conduit-connector-protocol` v0.9.0 to v0.12.0 (indirect), `miniredis` v2.39.0 to v2.41.0, Go 1.24.2 to 1.26.11.

### What changes for existing configurations

| Change | PR | Who is affected | What to do | Opt back in |
|---|---|---|---|---|
| Unknown parameters are rejected at Configure. The destination never declared `pollingPeriod`; a destination that sets it now fails. `pollingPeriod <= 0` and a negative `redis.database` are rejected (before: a panic, an Open failure). | #201 | Configs with extra keys | Remove the key | none |
| The source stops with an error when its connection drops. It no longer returns an empty record. | #201 | Everyone (bug fix) | Nothing; Conduit restarts the pipeline and the source resumes from the acked position | none |
| `mode: pubsub` (also the default when `mode` is unset) refuses to start: `REDIS_PUBSUB_LOSS_NOT_ACCEPTED`. Pub/sub is at-most-once. | #202 | Every pub/sub source and destination | Set `mode: stream` (the key becomes a stream key, not a channel name), or set `pubsub.allowMessageLoss: true`. Set `mode` explicitly either way. | `pubsub.allowMessageLoss: true` |
| Stream trimmed or entries deleted past the position: `REDIS_STREAM_GAP`, `REDIS_STREAM_GAP_UNVERIFIABLE`. Before: silent skip. | #203 | Streams with `MAXLEN`/`MINID` trimming or `XDEL` | Read faster than the trim, or raise `MAXLEN` | `stream.allowGap: true` |
| Stream deleted, recreated (also with IDs above the position), evicted, restored or failed over to a behind replica: `REDIS_STREAM_MISSING`, `REDIS_STREAM_RESET`. Before: silent skip or wait. | #204 | Redis without persistence, failover setups | Enable AOF, or fix the cause | `stream.allowReset: true` |
| A position written by v0.3.x (no replication ID) stops the first poll with `REDIS_STREAM_POSITION_UNVERIFIED`: a restart from an older snapshot or a failover to a lagging replica since the ack cannot be seen, and a build that accepted it silently skipped entries after it in a real-server reproduction (`5-0` resumed, read `100-0`, lost `6-0` and `7-0`). | #204 | Everyone upgrading with a v0.3.x position | Check the server was not restored or failed over since the last ack, then set the opt-in once | `stream.acceptUnverifiedUpgrade: true` |
| The stream destination refuses a server that cannot confirm a write reached disk (`REDIS_AOF_OFF`: `appendonly no` or Redis before 7.2) and waits for `WAITAOF 1 0` after every batch before acknowledging it. Before: acknowledged from memory, lost on a Redis crash. | #214 | Destinations on Redis without AOF | Enable `appendonly yes` (7.2+), or accept memory acknowledgement | `stream.acceptUnsyncedWrites: true` |
| The destination batches by default: `sdk.batch.size` 10000 and `sdk.batch.delay` 100ms (was 0, no batching). With the WAITAOF change, no batching meant one acknowledged record per second under `appendfsync everysec` (measured 1.0 rec/s against 9,842 at 10000). Records now wait up to the delay for their batch, and after a failure the unacknowledged records of a larger batch are redelivered. | #215 | Everyone using the destination | Set `sdk.batch.size: 0` to restore per-record writes (and per-record WAITAOF) | `sdk.batch.size: 0` |
| The stream destination refuses to open on a replica (`REDIS_DESTINATION_IS_REPLICA`). Before: every write failed with READONLY. | #214 | Destinations pointed at a replica | Point it at the primary | none |
| Failover to a promoted replica: `REDIS_STREAM_FAILOVER`; a replication ID change that links to nothing the position records (crash restart of a standalone server from an older RDB, a second failover): `REDIS_STREAM_FAILOVER_UNVERIFIABLE`, so **a standalone server restart that changes `master_replid` stops the source until `stream.allowFailover` is set**. Record positions become `<ms>-<seq>@<master_replid>`; plain positions from v0.3.x still resume (checked from the next poll on). v0.3.x cannot read the new positions; downgrade is not supported (see Notes). | #204 | Sentinel or managed failover setups | Replay what the old primary had not replicated | `stream.allowFailover: true` |
| Destination (stream mode) writes JSON numbers and booleans as their raw text. Booleans change from `1`/`0` to `true`/`false`; large and small numbers stop being rewritten (`1e+07`). | #205 | Destinations that wrote booleans or floats | Update readers of the stream | none (exact text is the new behavior) |
| Destination refuses values it cannot write exactly, with `REDIS_VALUE_UNSUPPORTED`: nested objects and arrays, null, duplicate field names, invalid UTF-8 or invalid `\u` escapes in names or values, and records without a payload (deletes). Before: rewritten silently, and deletes panicked. | #205 | Payloads with nested values, null, or delete records | Flatten the payload, or drop delete records upstream | `stream.writeNestedAsJSON: true` for objects, arrays and null only. Duplicates, invalid UTF-8/escapes and deletes have no opt-in. |
| Source refuses entries it cannot turn into JSON exactly (repeated field names, non-UTF-8 names or values): `REDIS_ENTRY_UNREPRESENTABLE`. Before: last wins, U+FFFD. | #206 | Streams written by other producers | Fix the producer | `stream.allowLossyValues: true` |

Notes:

- **Do not roll back to v0.3.0 or v0.3.1: there is no safe way back.**
  Downgrade is not supported, and it reintroduces the empty-record bug fixed in
  #201. Given a v0.4.0 position, v0.3.x either errors or returns an empty
  record with no error (21 of 40 runs against a real server). Once the engine
  acknowledges that record, the source restarts at `0-0` and replays the whole
  stream to the destination, the same failure as the #201 entry above. Conduit
  has no command that sets a source position: it can keep the stored v0.4.0
  position, which v0.3.x may turn into an empty record and a replay from `0-0`,
  or delete it, which replays from `0-0` at once. If you must run v0.3.x
  anyway, expect the whole stream to be replayed to the destination, and make
  sure the destination tolerates duplicates before you start. See the README,
  "Downgrade is not supported".
- Pub/sub delete records (no payload) are refused with `REDIS_VALUE_UNSUPPORTED`
  in the pub/sub destination too (before: nil-pointer panic). There is no
  opt-in.
- Redis acknowledges `XADD` from memory. Without `appendonly yes` and
  `appendfsync always`, a Redis crash can lose entries the destination already
  acked. See `docs/external-state.md`.
