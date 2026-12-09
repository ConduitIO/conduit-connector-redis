# Changelog

## v0.4.0 (planned; next minor over v0.3.1)

This is the release plan and migration guide for the Redis certification
stack: #201, #202, #203, #204, #205, #206. They ship together as **one
release, v0.4.0**. The version is a minor bump over v0.3.1 because the
connector is pre-1.0 and every breaking change below is a fail-closed change:
a configuration or condition that used to lose or rewrite data now stops with
a coded error (`[REDIS_...] message (parameter "x"). Fix: ...`).

Release plan:

- Owner: DeVaris. Merge in order #201, #202, #203, #204, #205, #206 (each
  child already contains its parent).
- After the last merge: set `specification.version` in `connector.yaml` to
  `v0.4.0` (the connector release gate deletes a tag whose version does not
  match), then tag `v0.4.0`. The release notes are this section.
- Do not tag a partial stack. #202, #205 and #206 are fail-closed changes that
  assume the read-loop fix in #201.

### What changes for existing configurations

| Change | PR | Who is affected | What to do | Opt back in |
|---|---|---|---|---|
| Unknown parameters are rejected at Configure. The destination never declared `pollingPeriod`; a destination that sets it now fails. `pollingPeriod <= 0` and a negative `redis.database` are rejected (before: a panic, an Open failure). | #201 | Configs with extra keys | Remove the key | none |
| The source stops with an error when its connection drops. It no longer returns an empty record. | #201 | Everyone (bug fix) | Nothing; Conduit restarts the pipeline and the source resumes from the acked position | none |
| `mode: pubsub` (also the default when `mode` is unset) refuses to start: `REDIS_PUBSUB_LOSS_NOT_ACCEPTED`. Pub/sub is at-most-once. | #202 | Every pub/sub source and destination | Set `mode: stream` (the key becomes a stream key, not a channel name), or set `pubsub.allowMessageLoss: true`. Set `mode` explicitly either way. | `pubsub.allowMessageLoss: true` |
| Stream trimmed or entries deleted past the position: `REDIS_STREAM_GAP`, `REDIS_STREAM_GAP_UNVERIFIABLE`. Before: silent skip. | #203 | Streams with `MAXLEN`/`MINID` trimming or `XDEL` | Read faster than the trim, or raise `MAXLEN` | `stream.allowGap: true` |
| Stream deleted, recreated (also with IDs above the position), evicted, restored or failed over to a behind replica: `REDIS_STREAM_MISSING`, `REDIS_STREAM_RESET`. Before: silent skip or wait. | #204 | Redis without persistence, failover setups | Enable AOF, or fix the cause | `stream.allowReset: true` |
| A position written by v0.3.x (no replication ID) stops the first poll with `REDIS_STREAM_POSITION_UNVERIFIED`: a restart from an older snapshot or a failover to a lagging replica since the ack cannot be seen, and v0.4.0 silently skipped entries after it in a real-server reproduction (`5-0` resumed, read `100-0`, lost `6-0` and `7-0`). | #204 | Everyone upgrading with a v0.3.x position | Check the server was not restored or failed over since the last ack, then set the opt-in once | `stream.acceptUnverifiedUpgrade: true` |
| The stream destination refuses a server that cannot confirm a write reached disk (`REDIS_AOF_OFF`: `appendonly no` or Redis before 7.2) and waits for `WAITAOF 1 0` after every batch before acknowledging it. Before: acknowledged from memory, lost on a Redis crash. | AOF PR | Destinations on Redis without AOF | Enable `appendonly yes` (7.2+), or accept memory acknowledgement | `stream.acceptUnsyncedWrites: true` |
| The destination batches by default: `sdk.batch.size` 10000 and `sdk.batch.delay` 100ms (was 0, no batching). With the WAITAOF change, no batching meant one acknowledged record per second under `appendfsync everysec` (measured 1.0 rec/s against 9,842 at 10000). Records now wait up to the delay for their batch, and after a failure the unacknowledged records of a larger batch are redelivered. | batching PR | Everyone using the destination | Set `sdk.batch.size: 0` to restore per-record writes (and per-record WAITAOF) | `sdk.batch.size: 0` |
| The stream destination refuses to open on a replica (`REDIS_DESTINATION_IS_REPLICA`). Before: every write failed with READONLY. | AOF PR | Destinations pointed at a replica | Point it at the primary | none |
| Failover to a promoted replica: `REDIS_STREAM_FAILOVER`; a replication ID change that links to nothing the position records (crash restart of a standalone server from an older RDB, a second failover): `REDIS_STREAM_FAILOVER_UNVERIFIABLE`, so **a standalone server restart that changes `master_replid` stops the source until `stream.allowFailover` is set**. Record positions become `<ms>-<seq>@<master_replid>`; plain positions from v0.3.x still resume (checked from the next poll on). v0.3.x cannot read the new positions, so reset the position to downgrade. | #204 | Sentinel or managed failover setups | Replay what the old primary had not replicated | `stream.allowFailover: true` |
| Destination (stream mode) writes JSON numbers and booleans as their raw text. Booleans change from `1`/`0` to `true`/`false`; large and small numbers stop being rewritten (`1e+07`). | #205 | Destinations that wrote booleans or floats | Update readers of the stream | none (exact text is the new behavior) |
| Destination refuses values it cannot write exactly, with `REDIS_VALUE_UNSUPPORTED`: nested objects and arrays, null, duplicate field names, invalid UTF-8 or invalid `\u` escapes in names or values, and records without a payload (deletes). Before: rewritten silently, and deletes panicked. | #205 | Payloads with nested values, null, or delete records | Flatten the payload, or drop delete records upstream | `stream.writeNestedAsJSON: true` for objects, arrays and null only. Duplicates, invalid UTF-8/escapes and deletes have no opt-in. |
| Source refuses entries it cannot turn into JSON exactly (repeated field names, non-UTF-8 names or values): `REDIS_ENTRY_UNREPRESENTABLE`. Before: last wins, U+FFFD. | #206 | Streams written by other producers | Fix the producer | `stream.allowLossyValues: true` |

Notes:

- Downgrade from v0.4.0 to v0.3.x is not supported: v0.3.0 and v0.3.1 do not reliably refuse a v0.4 position (they returned
  an empty record with no error in 21 of 40 runs against a real server). Reset the position before going back. See
  the README, "Downgrade is not supported".
- Pub/sub delete records (no payload) are refused with `REDIS_VALUE_UNSUPPORTED`
  in the pub/sub destination too (before: nil-pointer panic). There is no
  opt-in.
- Redis acknowledges `XADD` from memory. Without `appendonly yes` and
  `appendfsync always`, a Redis crash can lose entries the destination already
  acked. See `docs/external-state.md`.
