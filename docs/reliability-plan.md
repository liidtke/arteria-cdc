# Reliability, Fault Tolerance & 300+ Table Scaling Plan

Goal: harden `arteria-cdc` (`core/`, `engine/`, `kv/`, `plugins/{sqlserver,mongodb}`, `hydrate/{blood,dotnet}`), its generic client libraries (`../arteria/client/{blood,dotnet}`), and its single-node Arteria broker boundary (`../arteria/broker/`) for:

- **Zero silent data loss or memory corruption**
- **Fault tolerance & automatic error recovery**
- **Complete stability on a single node** (single Arteria broker, single KV store, single CDC engine)
- **300+ active tables/collections sending data concurrently**

## Non-Negotiable Invariants

Every phase must preserve the contracts in `AGENTS.md`:

- `core/` remains capability-clean (`caps: []`) and socket-free.
- Offloaded blobs (root + all chunks via `put_if_absent`) are durable before Arteria publish.
- All broker confirms must be zero-code before checkpoint CAS; checkpoint must be durable before source acknowledgement.
- Retention gaps (`RetentionGap`), auth failures, lease loss, and checkpoint CAS conflicts fail closed.
- Consumers never delete blobs, never ACK a missing blob or SHA-256 mismatch, and keep the wire/blob contract identical across `core/`, `hydrate/blood`, and `hydrate/dotnet`.

---

## 1. Critical Correctness, Data-Loss & Memory-Safety Bugs (Fix First)

### 1.1 MongoDB Snapshot Silently Truncates at 101 Documents & Leaks Cursors

`snapshot_find_command` (`plugins/mongodb/logic.blood:351-372`) sends a raw `find` command with `"limit": max_rows` (default `pipeline.max_events = 256`) but **omits `"batchSize"` and `"singleBatch": true`**, while `MongoSource.snapshot` (`plugins/mongodb/source.blood:189-225`) reads only `cursor.firstBatch` and computes `done = records.len() < max_rows`:

```blood
// plugins/mongodb/logic.blood:351-372
let out = "{\"find\":\"${collection}\",\"filter\":"
// ...
out.push(",\"sort\":{\"_id\":1},\"limit\":")
out.push_u64(limit)
```

```blood
// plugins/mongodb/source.blood:189-225
let cmd = snapshot_find_command(s.config.database, s.config.collection, state.after_id_json, max_rows, state.at_cluster_time_sec, state.at_cluster_time_inc)?
let reply = command_json(s.conn, s.config.database, cmd)?
let docs = parse_find_batch(reply)?
// ...
let done = records.len() < max_rows
```

MongoDB's default `find` `firstBatch` cap is **101 documents** (or fewer if documents hit the 16 MiB response cap). For any collection with `> 101` documents at the default `max_events = 256`, `firstBatch` returns 101 docs with an open server cursor (`cursor.id != 0`), `101 < 256` marks `done = true`, **all remaining rows are silently dropped**, and the server cursor leaks until timeout.

- **Fix:** Set `"singleBatch": true, "batchSize": limit`, parse `cursor.id`, and treat the snapshot as complete only when `records.len() == 0` (or `cursor.id == 0 && records.len() < max_rows` when `singleBatch` is not used, issuing `killCursors` on any non-zero cursor).

### 1.2 C Shim Heap Use-After-Free / Double-Free in `sqlserver_shim.c`

`blood_cdc_sqlserver_query` (`plugins/sqlserver/sqlserver_shim.c:445-520`) aliases `c->result` into `Writer w` and only writes back `c->result = w.buf` at the end of the function:

```c
// plugins/sqlserver/sqlserver_shim.c:445-520
Writer w;
w.buf = c->result; w.cap = c->result_cap; w.len = 0; w.oom = 0;
// ... w_bytes() may realloc(w->buf) and free the old pointer ...
if (fr != SQL_SUCCESS && fr != SQL_SUCCESS_WITH_INFO) {
    // ...
    return -1; // c->result still points to freed memory!
}
```

If `SQLDescribeCol`, `SQLFetch`, or `fetch_cell` fails after `w_reserve` calls `realloc` and moves the buffer, `c->result` remains a dangling pointer; the next query or `blood_cdc_sqlserver_close` triggers a **double-free / segfault**.

- **Fix:** Always sync `c->result = w.buf; c->result_cap = w.cap;` on every error exit path (via a single `goto cleanup`), and shrink `c->result` (and Blood `scratch` buffers) back to a baseline (e.g., 64 KiB) after oversized queries.

### 1.3 SQL Server UTF-16 Surrogate-Pair Corruption Across 4 KiB Chunks

In `plugins/sqlserver/sqlserver_shim.c:349-366` (`append_utf16le_as_utf8`), if a 4-byte Unicode character's high surrogate (`0xD800..0xDBFF`) lands on the last 2 bytes of a `SQLGetData` chunk (`chunk[4098]`) and its low surrogate (`0xDC00..0xDFFF`) arrives in the next chunk, both halves are replaced with `U+FFFD`.

- **Fix:** Carry a `uint32_t pending_high_surrogate` across `SQLGetData` loop iterations in `fetch_cell`, emitting `U+FFFD` only if the string ends with an unpaired high surrogate.

### 1.4 SQL Server Snapshot Does Not Use `SNAPSHOT` Isolation

`SqlServerSource.validate` checks `ALLOW_SNAPSHOT_ISOLATION = 1`, and `SqlServerSource.snapshot` reads `sys.fn_cdc_get_max_lsn()` once on page 1, then executes each page as a separate autocommit `READ COMMITTED` query (`plugins/sqlserver/source.blood:231-325`). Concurrent writes cause torn multi-page snapshots and shared locks on OLTP tables. Additionally, `sql_value_literal` formats `Timestamp` as `N'...'` without `CONVERT`/ISO-8601 `T`, which can fail or mis-order under non-English `SET DATEFORMAT`.

- **Fix:** Wrap v1 table snapshots in a single `SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRAN` session (or implement DBLog watermark chunking v2 from `core/snapshot.blood`), and emit typed `CONVERT(...)` literals for date/time/binary PK predicates.

### 1.5 Cross-Connection Tag Collision -> Wrong Message ACKed in C# `CdcConsumer`

`Arteria.Cdc.Client`'s `CdcConsumer` (`hydrate/dotnet/Arteria.Cdc.Client/CdcConsumer.cs:152-158, 228-231`) uses `ConsumeAsync` (discarding the originating `Connection`) and settles with `AckAsync(tag)` / `NackAsync(tag)` (which resolves `_current` via `Connected()`):

```csharp
// hydrate/dotnet/Arteria.Cdc.Client/CdcConsumer.cs:152-158
public Task ConsumeAsync(string subscription, uint credit, Action<Delivery> onDelivery) =>
    _client.ConsumeAsync(subscription, credit, onDelivery);
public Task StopConsumingAsync(string subscription) => _client.StopConsumingAsync(subscription);
public Task AckAsync(ulong tag) => _client.AckAsync(tag);
public Task NackAsync(ulong tag, bool deadLetter, string reason) => _client.NackAsync(tag, deadLetter, reason);
```

Arteria delivery tags restart from `1` on every new TCP connection. If a single-node broker restarts while a delivery is being hydrated, `CdcConsumer` can send `ACK(tag)` on the **new** connection and **silently ACK an unrelated newly-delivered message**. (`Arteria.Wolverine.CSharp` already avoids this with `ConsumeWithConnectionAsync` + `AckOnAsync`/`NackOnAsync`.)

- **Fix:** Switch `CdcConsumer` to `ConsumeWithConnectionAsync` + `AckOnAsync`/`NackOnAsync`.

### 1.6 Latent Silent Data Loss on In-Process Batch Retry in Both DB Plugins

- `SqlServerSource.poll_batch` (`plugins/sqlserver/source.blood:178, 214`) advances `s.cursor` before the engine commits the checkpoint, and then picks `if cursor_after(s.cursor, base) { s.cursor } else { base }`. If `poll_batch` is ever retried in-process with the uncommitted `from` checkpoint, it skips the uncommitted rows.
- `MongoSource.poll_batch` (`plugins/mongodb/source.blood:68-140`) keeps `s.watch` open across errors and uncommitted batches; retrying `poll_batch` with the old `from` token reads from the already-advanced cursor and skips the uncommitted events.

- **Fix:** Only advance `s.cursor` in SQL Server when `acknowledge()` confirms commit (or store `last_committed` separately from pending `(3, 4)` carry-over); destroy and recreate `s.watch` on any stream error or whenever `from` does not match the last delivered position.

---

## 2. Fault Tolerance & Complete Single-Node Stability

Running stably on **one Arteria node, one KV node, and one engine host** requires every transient dependency hiccup (DB restart, Kvrocks restart, broker restart, idle TCP reset, disk-full alarm, slow query) to recover automatically without crashing, wedging, or leaking resources.

### 2.1 Engine Exits on Any Transient Source, KV, or Broker `ConfirmRejected` Failure

In `engine/runtime.blood`:

- `run_sql_impl` (`650-661`) and `run_mongo_impl` (`729-740`) fail the process immediately on any `SourceError.Io` (ODBC disconnect, SQL Server failover/restart, Mongo primary stepdown/transient network error).
- `acquire_lease`, `renew_lease`, `read_checkpoint_raw`, `write_blob_writes`, and `commit_checkpoint` fail the process immediately on any `KvError.{Io, Timeout, Unavailable}` (e.g., single-node Kvrocks restart or idle socket drop).
- `client_error_retryable` (`264-270`) omits `arteria.wire.Code.Busy` and `Code.Full`:
  ```blood
  // engine/runtime.blood:264-270
  pub fn client_error_retryable(e: arteria.client.Error) -> bool {
      match e {
          .Io(_) => true,
          .Closed(_, _) => true,
          .Broker(code, _) => code == .ShuttingDown || code == .Internal,
          .Config(_) | .Protocol(_) => false,
      }
  }
  ```
- `publish_prepared` (`395-415`) only retries `.Client(e)`. A `PipelineError.ConfirmRejected { code }` with `Code.Full` (single-node broker disk alarm or partition `max_bytes` temporarily full), `Code.Busy`, `Code.ShuttingDown`, or `Code.Internal` immediately crashes the engine instead of backing off and retrying.

- **Fix:** Implement a structured supervisor/recovery loop in `engine/runtime.blood`:
  - Classify errors strictly into **fail-closed/fatal** (`RetentionGap`, `Auth`, `Unsupported`, `CheckpointConflict`, `LeaseLost`, `Config`) vs **transient/recoverable** (`SourceError.Io`, `KvError.{Io, Timeout, Unavailable}`, `Client.{Io, Closed, Broker(Busy|ShuttingDown|Internal|Full)}`, `ConfirmRejected(Full|Busy|ShuttingDown|Internal)`).
  - On transient source error: close and reopen `SqlServerSource`/`MongoSource` with jittered exponential backoff while keeping the lease renewed and watching signals.
  - On transient KV error: retry idempotent ops (`get`, `put_if_absent_many`, `cas`, `renew_lease`) with bounded backoff up to the lease margin; if lease renewal fails past a safe fraction of `lease_ttl_ms`, stop polling/publishing immediately (fencing) and re-enter `acquire_lease`.

### 2.2 Idle Producer Connection Killed Every 30s (`3 * heartbeat_ms`) on Sparse Tables

In `../arteria/client/blood/conn.blood:684-703`, `read_watched` checks `now >= conn.last_rx_ns + 3 * heartbeat_ms` **before** reading the socket, and `arteria-cdc` never calls `ping`/reads the broker while idle.

- When a source is idle longer than `3 * heartbeat_ms` (default 30 s), the broker drops the silent client; even if the broker's `PING` is sitting in the kernel socket buffer, `read_watched` kills the connection on the next `publish_batch`.

- **Fix:**
  1. In `../arteria/client/blood/conn.blood`: attempt a non-blocking drain/parse before firing the silence timeout, and expose a lightweight `Client.poll_keepalive()` (or periodic `ping` during idle).
  2. In `engine/runtime.blood`: call `client.poll_keepalive()` (or `client.ping()` on a `heartbeat_ms` timer) during idle poll loops so single-node broker connections stay warm.

### 2.3 SIGTERM Hangs Indefinitely During Broker Outage or Lease Acquisition

- `publish_prepared` (`engine/runtime.blood:369-416`) loops forever when `max_attempts == 0` without checking `signals`.
- `acquire_lease` (`engine/runtime.blood:202-234`) sleeps up to `2 * lease_ttl_ms + 1s` without checking `signals`.
- `snapshot_sql_impl` and `snapshot_mongo_impl` do not open `SignalWatcher`, do not acquire a source lease (so a concurrent `run` and `snapshot` can collide), and hardcode `max_attempts = 4`.

- **Fix:** Thread `signals` into `acquire_lease`, `publish_prepared`, and `snapshot_*` using `sleep_idle`; acquire the lease (or a coordinated snapshot lock) during `snapshot`.

### 2.4 FFI Calls Can Hang Forever and Silently Expire the Engine Lease

- `plugins/sqlserver/sqlserver_shim.c` sets neither `SQL_ATTR_LOGIN_TIMEOUT` nor `SQL_ATTR_QUERY_TIMEOUT`. A blocked SQL Server query or blackholed TCP connection hangs the engine forever, expiring the lease while the process still thinks it owns it.
- `plugins/mongodb/mongodb_shim.c` relies on libmongoc's default 30 s `serverSelectionTimeoutMS` — equal to default `lease_ttl_ms = 30_000`.
- `apply_polled_batch` (`engine/runtime.blood:551-609`) renews the lease inside `publish_prepared`, but `run_sql_impl`/`run_mongo_impl` do not update `lease_at_ms` from it, and a long `write_blob_writes` (large chunked batch to S3/Kvrocks) happens *before* renewing the lease.

- **Fix:** Configure explicit DB connect/query/socket timeouts strictly below `lease_ttl_ms / 3` (e.g., 5–8 s), renew the lease right before `write_blob_writes` and before `commit_checkpoint`, and abort/fence if elapsed time since last confirmed renewal exceeds `lease_ttl_ms * 2 / 3`.

### 2.5 KV Backend Single-Node & Failover Gaps

- **`kv/resp.blood` (`150-425`):**
  1. On a **single-node** Kvrocks setup, an idle TCP reset or brief restart immediately fails the operation (`finish_err` closes the client and returns `Err` without retrying once on a fresh connection).
  2. In `put_if_absent_many` (`228-271`), `finish_ok(mut s, move client)` is called **before** inspecting the `MULTI`/`EXEC` replies. If a server returns `READONLY`, `OOM`, or `EXECABORT`, the broken/replica connection is kept instead of dropped/rotated.
  3. Sending an entire batch of chunked blobs in one giant `MULTI`/`EXEC` can hit Kvrocks memory/output-buffer limits; chunk `put_if_absent_many` into bounded sub-batches (e.g., `<= 64` commands or `<= 4 MiB` per `MULTI`/`EXEC`).
  4. `RespKv.open` fails immediately if Kvrocks is still booting; add bounded startup retry with backoff.
- **`kv/embedded.blood` + `kv/blobd.blood` (critical for 1-node pure-Blood setups):**
  1. **No background TTL sweep / GC:** `EmbeddedKv` only deletes expired keys lazily inside `live_value` on `get`. Blobs filtered out by consumers or read once stay on disk **forever** until disk exhaustion (`kv.Error.Exhausted`). Add a periodic expiry scanner over `\0exp:*` keys plus `blob_gc` compaction.
  2. `blobd.blood` hardcodes `ttl_ms = 0` on `PUT /blob/{key}`, has no body size cap (OOM vector), ignores the host in `--listen` (always binds `0.0.0.0` — same in `metrics_listen` at `engine/main.blood:769`), has no `/health` route, and has no SIGTERM graceful shutdown to close/flush `EmbeddedKv`.
- **`kv/http_s3.blood`:**
  1. `put_if_absent` (`300-317`) issues a full `GET` before every `PUT` (downloading existing blobs instead of trying `PUT If-None-Match: *` first and only `HEAD`ing on HTTP 412).
  2. No retries on S3 HTTP `429`/`500`/`502`/`503`/`504` (`SlowDown` / transient errors).
  3. `put_if_absent_many` in `engine/kv_backend.blood` runs S3 PUTs serially instead of bounded concurrency.

### 2.6 Disaster-Recovery Rewind Mismatch & MongoDB Snapshot Expiry

- **DR runbook is broken:** `engine/backup.blood:110` generates `arteria-cdc rewind ... --from-ms <ts>`, while `engine/main.blood:296` rejects `--from-ms` with exit code 2 (`--from-ms is not supported; use --earliest`). On a 300-table database, `--earliest` forces replaying days of CDC/oplog history instead of the 5–15 minute S3 backup window.
  - **Fix:** Implement `--from-ms` using `sys.fn_cdc_map_time_to_lsn('largest less than or equal', ...)` for SQL Server and `startAtOperationTime` (`t = from_ms / 1000`) for MongoDB.
- **MongoDB long snapshots die with `SnapshotTooOld` (246):** `MongoSource.snapshot` pins `atClusterTime` from page 1 across all pages; MongoDB's default `minSnapshotHistoryWindowInSeconds` is **300 seconds**. Any snapshot taking >5 min fails permanently because the expired timestamp is persisted in KV.
  - **Fix:** Support DBLog watermark v2 incremental snapshots (already modeled in `core/snapshot.blood`) or fallback to `readConcern: "majority"` + change-stream overlap from the initial `operationTime` when `SnapshotTooOld` (246) occurs.
- **MongoDB poison-pill `operationType`:** `plugins/mongodb/logic.blood:98` fails closed with `Unsupported` on any `operationType` other than `insert`/`update`/`replace`/`delete`/`drop`/`rename`/`invalidate`. A benign DDL event (`modify`, `createIndexes`, `dropIndexes`, `create`, `shardCollection`, `dropDatabase`) will permanently wedge the engine on every restart.
  - **Fix:** Explicitly handle or advance past non-data DDL/index events (emitting a lifecycle record or skipping with checkpoint advance per config).

---

## 3. Scaling to 300+ Active Tables Sending Data

Today, **both plugins and the engine config are fundamentally 1 table/collection per OS process**:

- `EngineConfig` (`engine/config.blood:52-59`) accepts a single `source.table` + `source.capture_instance` or a single `source.mongo_collection`.
- `plugins/mongodb/mongodb_shim.c:235` only wraps `mongoc_collection_watch`, never `mongoc_database_watch`.

Running 300+ tables with the current 1-table-per-process architecture multiplies overhead by 300×:

- 300+ OS processes, 300+ ODBC / `libmongoc` connection pools, 300+ Arteria TCP connections, 300+ Kvrocks TCP connections, 300+ lease renewals every 10 s, 300+ metrics ports.
- **SQL Server:** 300+ redundant `sys.fn_cdc_get_max_lsn()` + `min_lsn` + `_CT` polls per cycle.
- **MongoDB:** `MONGO_WATCH_MAX_AWAIT_MS = 50` (`plugins/mongodb/logic.blood:284`) causes each idle collection stream to send ~20 `getMore`/s -> **~6,000 idle `getMore` commands/s** for 300 collections.

### Required Multi-Table Improvements

1. **Multi-table Engine Config & Per-Table Checkpoint Map (`engine/config.blood`, `core/`, `engine/runtime.blood`):**
   - Support `[[source.tables]]` (or include/exclude patterns + auto-discovery from `cdc.change_tables` / MongoDB database watch) in one `arteria-cdc` process per source DB.
   - Store **per-table checkpoints** (e.g., `cdc:v1:checkpoint:<source>:<table>` or batched multi-key checkpoint update) while sharing **one source lease**, **one Arteria `Client`**, and **one KV handle**.
   - Add **per-table error isolation / quarantine policy** (`fail_fast` vs `quarantine_table` + metric/alert) so DDL capture-instance rotation or a retention gap on 1 of 300 tables does not halt the other 299 tables.

2. **MongoDB: Switch to Database-Level Change Stream (`mongoc_database_watch`):**
   - Add `mongoc_database_watch` (and optional `$match: { "ns.coll": { "$in": [...] } }` pipeline) in `plugins/mongodb/mongodb_shim.c`.
   - All 300+ collections in a database share **1 Change Stream cursor, 1 resume token, 1 TCP connection, and 1 `getMore` loop**, cutting server cursor memory and idle `getMore` traffic by 300×.
   - Use adaptive `maxAwaitTimeMS`: keep `50 ms` only when draining active bursts and raise to `poll_wait_ms` (e.g., `500–1000 ms`) once idle.

3. **SQL Server: Fair Multi-Table Scheduler & Shared Metadata Polling:**
   - Query `sys.fn_cdc_get_max_lsn()` **once per poll cycle** (and `cdc.change_tables` / `min_lsn` periodically or batched in one query) instead of 300 times.
   - Add **per-table adaptive backoff** (idle tables back off to `poll_wait_ms`; active tables stay hot) and **round-robin / deficit-weighted batching** so 1 high-volume table cannot starve 299 other tables.
   - Periodically re-check `cdc.change_tables` during `run` to detect live capture-instance rotations instead of only checking once at startup (`SqlServerSource.open`/`validate`).
   - Coalesce records from multiple tables polled in the same tick into one `KvBackend.put_if_absent_many` and one `client.publish_batch` call (preserving per-table LSN ordering and committing only the checkpoints of tables whose confirms all succeeded).

4. **Single-Node Arteria Broker Limits for 300+ Topics (`../arteria/broker/`):**
   - **File descriptors (`EMFILE`):** In `../arteria/broker/store/log.blood:47`, every partition keeps **every segment file open** (`fd` per segment). With 300 topics × 4 partitions × 4 sealed segments (24–48 h `min_age_ms`), a single broker holds **~4,800+ open FDs**, exceeding typical Linux `ulimit -n` (1024/4096).
     - *Improvements:* Keep CDC topics at `partitions = 1` (or 2) for low/medium-volume tables and higher only for hot tables; close FDs of sealed segments in Arteria's `Log` (or keep an LRU FD cache for sealed segments); check/warn on `RLIMIT_NOFILE` at startup; expose topic `min_age_ms`/`partitions` in `arteria-cdc`'s `EngineConfig` (`engine/runtime.blood:311` currently hardcodes `declare_topic(msg.topic, 0)` with `min_age_ms = 0`).
   - **`fsync` amplification under `sync = "group"`:** Publishing 300 different topics in one batch triggers up to 300 separate segment `fsync()` calls per batch on a single volume. Consider per-table topic grouping for low-rate tables or coalescing bursts per table before flushing.
   - **`topology.json` rewrite storm:** `../arteria/broker/core/declare.blood:31` rewrites and fsyncs `topology.json` on every single `DeclareTopic` — 300 sequential declares = 300 full file rewrites. Supporting pre-declared topics / batched declares or pipelined client replay removes multi-second startup/reconnect stalls.
   - **`dedup_max = 100_000`:** Across 300 active tables sending bursts, the broker's global dedup table (`../arteria/broker/config.blood:199`) can evict recent IDs in seconds under high throughput — size `dedup_max` appropriately for 300+ tables so post-reconnect batch retries still deduplicate cleanly.

---

## 4. Client Library Reliability Improvements

### 4.1 Blood Generic Client (`../arteria/client/blood/`)

- **`Code.Busy` is not retryable (`client.blood:77-88`):** `after_transport_error` explicitly checks `code == .Busy`, but `retryable()` returns `false` for `.Busy`, aborting `open_once` and `next_delivery` immediately on load-shedding. Add `.Busy` (and `.Full` where appropriate).
- **Sequential 300-RTT reconnect replay (`client.blood:163-175`):** `replay()` awaits each `DeclareTopic` one-by-one. With 300+ topics, every reconnect stalls for 300 RTTs (and `engine/runtime.blood:397` clears `declared_topics` and re-sends them a second time). Pipeline declaration frames on reconnect and avoid clearing `declared_topics` when `Client` already owns replay.
- **Stale-connection ACK/NACK (`client.blood:597-618`):** `Client.ack`/`nack` uses `send_on`, which will dial a *new* connection if disconnected and send the old connection's `tag` on the new connection (cross-connection tag hazard). Bind deliveries/tags to a connection generation ID and drop settlements for stale generations.
- **Unbounded `conn.pending` (`conn.blood:729, 909`):** Cap buffered unsolicited `DELIVER` frames on mixed publish+consume clients.

### 4.2 Blood Hydration Adapter (`hydrate/blood/`)

- **Single-node transient KV failure (`hydrate.blood:149-184`):** `RespReader.get`/`get_many` drops the connection and immediately returns `HydrateError.Kv` without retrying once on a fresh connection.
- **Missing `cdc_blob_missing_total` observability (`hydrate.blood`):** Unlike the .NET hydrator, Blood `CdcConsumer` has no counter/alert callback when `BlobMissing` or `HashMismatch` occurs.
- **Unbounded `chunk_count` before `MGET` (`hydrate.blood:483-490`):** `hydrate_batch` appends up to 65,535 chunk keys to `MGET` *before* checking `uncompressed_len > max_uncompressed` (`line 506`). Validate `uncompressed_len` and `chunk_count` before building `keys`.
- **No error recovery on `ack`/`nack` in `run`/`run_batch` (`live.blood:34-36, 56-58, 86, 163`):** If the broker drops between `next_delivery` and `ack`/`nack`, `CdcConsumer.run` exits instead of letting the client reconnect and redeliver. Also, `run_batch` invokes `handle(record)` for all messages in the batch before settling any of them; settling per item or bounding partial failure is safer.

### 4.3 .NET Generic Clients (`../arteria/client/dotnet/Arteria.Client*`)

- **`PublishBatchAsync` ignores `max_frame` (`Client.cs:478-506`, `Client.fs:450-472`):** Unlike `PublishLoopAsync`, `PublishBatchAsync` never measures encoded message bytes against `c.Session.MaxFrame` (default ~1.1 MiB). Publishing a batch of inline CDC envelopes can exceed `max_frame` and cause the broker to kill the connection with `TooLarge`.
- **Duplicate `DeclareSubscription` leak in C# (`Client.cs:390`):** `DeclareSubscription` is a `sealed record` whose `Topics` property is `IReadOnlyList<string>` (`List<string>`), which uses **reference equality** in C# records. Repeated `DeclareSubscriptionAsync` calls accumulate duplicates in `_declares` forever and replay all of them on every reconnect.
- **C# `WriteAsync` timeout does not fail the connection (`Connection.cs:186-190`):** Unlike `Connection.fs:121`, `Connection.cs` throws `"write timed out"` without calling `Fail(e)` — leaving a half-written frame on the stream when called from `DispatchAsync(Ping -> Pong)`. Also, sending `Pong` awaits `WriteAsync` directly on `ReadLoopAsync`, stalling all incoming reads if the socket send buffer is full.
- **No client-initiated `PING` watchdog (`Connection.cs:229`, `Connection.fs:149`):** If `Heartbeat == 0` (disabled on broker), a half-open TCP socket hangs indefinitely.
- **Handle leaks on reconnect (`Connection.cs:150-165`, `Connection.fs:92-100`, `Client.cs:648`):** `_writeLock`, `_publishWindow`, and `_stop` (`CancellationTokenSource` / `SemaphoreSlim`) are never disposed on `Fail()` or `DisposeAsync()`.
- **`PublishAsync` / `PublishLoopAsync` window mismatch (`Client.cs:430-458`, `Client.fs:402-427`):** `PublishAsync` acquires a permit on `connection.PublishWindow`, then `PublishLoopAsync` writes to whatever `Connected()` returns after a reconnect (mismatching permits across connections).
- **Single-node `CLOSE(Busy)` backoff (`Client.cs:129-145`, `Client.fs:172-183`):** If a single-node broker was connected for `>= 5s` and sends `CLOSE(Busy)`, `failed` resets to `0` and the client immediately slams the busy node without backing off.

### 4.4 .NET Hydration & Wolverine Adapters (`hydrate/dotnet/` + `../arteria/client/dotnet/Arteria.Wolverine*`)

- **`RedisCdcBlobStore` cascading disconnect storm (`CdcBlobStore.cs:78-105, 143-160`):**
  1. On a **single-node** Kvrocks deployment (`count = 1`), `ExecuteAsync` only tries once — zero retry after dropping a stale connection.
  2. When one of 64 concurrent deliveries hits a `RedisTimeoutException`, `DropConnectionAsync` **disposes the shared `ConnectionMultiplexer`** out from under the other 63 in-flight deliveries, triggering `ObjectDisposedException` (not matched by `IsTransient`).
  3. `GetManyAsync` (`line 61`) is missing `.WaitAsync(ct)`.
  4. `_gate` (`SemaphoreSlim(1,1)`) serializes connects across *all* endpoints.
  - *Fix:* Use `AbortOnConnectFail = false` with `StackExchange.Redis`'s native reconnect (replacing a multiplexer only after sustained disconnected state and never mid-flight on a single timeout), add a 1-retry-with-short-backoff path for single-node transient failures, and add `.WaitAsync(ct)` on `GetManyAsync`.
- **Native memory leak in `CdcHydrator` (`CdcHydrator.cs:56`):** `static readonly ThreadLocal<Decompressor>` never disposes unmanaged `ZSTD_DCtx` handles when thread-pool threads retire. Replace with a bounded `ConcurrentBag<Decompressor>` / `ObjectPool` or `IDisposable` pool.
- **`CdcHydrator.HydrateBatchAsync` (`CdcHydrator.cs:129-175`):** Validate `UncompressedLen <= MaxUncompressedBytes` and `ChunkCount` before expanding keys into `MGET`, wrap `OnAlert?.Invoke(...)` in `try/catch` so alert hook failures don't mask `CdcBlobMissingException`, and consider per-item results so one missing blob doesn't abort the rest of the batch.
- **`CdcConsumer` ordering & graceful shutdown (`CdcConsumer.cs:228-256, 276`):**
  - Default `MaxConcurrentDeliveries = 64` breaks `Mode.Ordered` (concurrent `Task.Run` reorders same-key deliveries). Enforce concurrency `1` (or per-partition/per-key sequential dispatch) when `Mode == Mode.Ordered`.
  - `StopAsync()` does not await in-flight `DispatchAndSettleAsync` tasks, and `CdcConsumer` does not dispose `_deliverySlots`.
- **Wolverine 300+ tables & shutdown (`ArteriaCdcWolverine.cs`, `Transport.cs`, `Transport.fs`):**
  - **Shared DTO type collision (`ArteriaCdcWolverine.cs:40-41`):** `MapTable<T>` calls `MapTypeToTopic(typeof(CdcChange<T>), topicName)`, overwriting the single dictionary entry if two tables map to the same `T` — silently dropping listener bindings for earlier tables.
  - **Shutdown race (`Transport.cs:220-230, 362`):** `ArteriaListener.StopAsync()` returns without draining in-flight `ProcessDeliveryAsync` tasks before `ArteriaTransport.DisposeAsync()` tears down `ArteriaClient` and `RedisCdcBlobStore`.
  - **300 tables in one subscription:** Binding 300 topics to one default subscription shares 64 credits and 1 `$dlq` — one broken/slow table can starve the other 299. Provide a helper/convention in `UseArteriaCdc` to shard subscriptions by domain/tier (critical vs bulk tables) and support batched/parallel topic declaration on `StartAsync`.
  - **F# Wolverine parity (`Arteria.Wolverine/Transport.fs:349-366`):** Missing `DeliveryAckException` / `DeliveryRetryException` / `DeliveryDeadLetterException` handling and `MapTopicToType`/`MapTypeToTopic` overrides, blocking clean F# CDC hydration.

---

## 5. Recommended Execution Order & Verification

### Phase 1 — Immediate (Correctness & Memory Safety)

- [x] Fix MongoDB snapshot `singleBatch`/`batchSize`/`cursor.id` truncation (`plugins/mongodb/`).
- [x] Fix `sqlserver_shim.c` `realloc` dangling pointer + UTF-16 surrogate split + ODBC/Mongo timeouts.
- [x] Fix SQL Server snapshot `SNAPSHOT` isolation transaction & typed `CONVERT` PK predicates.
- [x] Fix plugin cursor reset on uncommitted batch retry (`plugins/sqlserver/`, `plugins/mongodb/`).
- [x] Fix C# `CdcConsumer` cross-connection tag ACK bug (`ConsumeWithConnectionAsync` + `AckOnAsync`).
- [x] Fix `PublishBatchAsync` `max_frame` splitting in C#/F# `ArteriaClient` and `DeclareSubscription` equality in C#.

**Verification:** `blood check && blood test && blood lint`, `dotnet test hydrate/dotnet/Arteria.Cdc.slnx`, `dotnet test ../arteria/client/dotnet`, plus snapshot > 256 docs regression test for MongoDB and reconnect-tag regression test for `CdcConsumer`.

### Phase 2 — Single-Node Resilience (Fault Tolerance & Error Recovery)

- [x] Add engine supervisor recovery for transient `SourceError.Io`, `KvError`, `Code.Busy`/`Code.Full`, and `ConfirmRejected` — keeping `RetentionGap`/lease loss strictly fail-closed, renewing leases across long blob writes, and wiring `signals` into all retry/lease/snapshot waits.
- [x] Fix idle Blood client silence watchdog (`../arteria/client/blood/conn.blood` + engine keepalive), `Code.Busy` retryability, and stale-connection `ack`/`nack` generation guard.
- [x] Harden `kv/resp.blood` (single-node retry, `MULTI/EXEC` error rotation, bounded sub-batching), `kv/embedded.blood` + `kv/blobd.blood` (background TTL GC, body limit, bind host, `/health`, SIGTERM drain), and `kv/http_s3.blood` (conditional PUT before HEAD, 429/5xx retry).
- [x] Fix `RedisCdcBlobStore` multiplexer lifecycle, `CdcHydrator` Zstd pool & `chunk_count` guard, `CdcConsumer` `Mode.Ordered` + graceful drain, Blood hydrator KV retry + `cdc_blob_missing_total`, and .NET `Connection` timeouts/disposal.
- [x] Implement `rewind --from-ms` so single-node S3 backup/restore DR matches `engine/backup.blood`, handle MongoDB DDL `operationType` events, and handle MongoDB `SnapshotTooOld` (246).

**Verification:** Single-node chaos matrix (restart SQL Server, MongoDB, Kvrocks, and Arteria broker individually during active load and after >60 s idle; send SIGTERM during broker outage; verify 0 message loss, 0 hangs, clean recovery).

### Phase 3 — 300+ Table Scale

- [x] Implement multi-table `arteria-cdc` engine (`[[source.tables]]`, shared ODBC/broker/KV/lease, per-table checkpoints, adaptive backoff, fair round-robin/deficit scheduling, per-table quarantine policy, periodic SQL capture-instance rotation check).
- [x] Add MongoDB `mongoc_database_watch` with adaptive `maxAwaitTimeMS` so 300+ collections share 1 cursor and 1 resume token.
- [x] Pipeline `DeclareTopic` replay in Blood/.NET clients and stop double-declaring topics in `engine/runtime.blood`; expose topic `min_age_ms`/`partitions` in `EngineConfig`.
- [x] Harden single-node Arteria broker for 300+ topics (sealed-segment FD management, `RLIMIT_NOFILE` check, `topology.json` batching, `dedup_max` sizing).
- [x] Fix Wolverine multi-table `MapTable<T>` shared DTO collision, `StopAsync` in-flight drain, subscription sharding helpers, and F# Wolverine parity.

**Verification:** 300-table single-node stress test (1 broker + 1 Kvrocks + 1 `arteria-cdc` + 1 Wolverine consumer) verifying steady FD count, steady RAM, zero idle `getMore`/Kvrocks churn, fair latency across all 300 tables, and clean single-node restart recovery.
