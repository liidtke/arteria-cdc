# Performance & Code Quality Remediation Plan

Goal: eliminate the measured idle resource burn, KV-offload latency cliffs, tail-latency stalls,
concurrency/FFI bugs, and hot-path allocation/cloning overhead in `arteria-cdc` without weakening
any durability or wire-contract invariant.

## Measured Baseline (2026-12-30)

From `tests/integration/results/tables.md` and `tests/integration/results/b4/tables.md`:

| Scenario | Metric | Observed Baseline | Primary Cause |
| --- | --- | --- | --- |
| **B0 Idle (30s, 0 events)** | Kvrocks disk writes | **1,304.06 MiB** (~43 MB/s) | SQL Server tight idle spin + `renew_lease` (`EVAL`/`PEXPIRE`) every iteration |
| **B0 Idle (30s, 0 events)** | Kvrocks commands | **63,154** (`2,105 ops/s`; `15,788` `HELLO`) | New TCP+RESP connection opened/closed on every KV op |
| **B0 Idle (30s, 0 events)** | `arteria-cdc` CPU | **5.09 s** (`0.17` avg cores) | `SqlServerSource.poll_batch` ignores `max_wait_ms`; `run_sql_impl` has no sleep |
| **B2 Mongo Inline (1k)** | E2E write→ACK p95 / p99 | **1,041 ms / 1,046 ms** (vs p50 `53 ms`) | `MongoSource.poll_batch` blocks full `maxAwaitTimeMS` (1s) on partial batches |
| **B4 SQL Server Always-KV (1k)** | Batch commit avg / p99 | **305.3 ms / 497.5 ms** (vs `5.2 ms` B2) | 1,000 sequential `put_if_absent` ops × 1,444 new RESP `HELLO` handshakes |
| **B4 Mongo Always-KV (1k)** | Batch commit avg / p99 | **502.5 ms / 993.3 ms** (vs `5.8 ms` B2) | 1,000 sequential `put_if_absent` ops × 2,676 new RESP `HELLO` handshakes |

## Non-Negotiable Invariants

Every phase must preserve the contracts in `AGENTS.md`:

- `core/` remains capability-clean (`caps: []`) and socket-free.
- Offloaded blobs (root + all chunks via `put_if_absent`) are durable before Arteria publish.
- All broker confirms are zero-code before checkpoint CAS; checkpoint is durable before source ack.
- Wire/blob contract (45-byte big-endian header, SHA-256 over uncompressed canonical JSON,
  `cdc:v1:blob:<source>:<event_id>` + `:0..:N-1` chunks, canonical key escaping) remains identical
  across `core/`, `hydrate/blood/`, and `hydrate/dotnet/`.
- Consumers never delete blobs, never ACK missing/corrupt blobs, and filter before KV reads.

---

## Phase 1 — Engine Loop, Persistent KV & Pipelined Offload (P0)

**Target:** Cut B0 idle Kvrocks I/O and CPU by >99% and collapse B4 offload commit latency from
300–500 ms toward ~10–25 ms.

- [x] **1.1 Stop SQL Server idle busy-spin & enforce `max_bytes`**
  - `plugins/sqlserver/source.blood`: stop discarding `max_wait_ms` and `max_bytes`
    (`poll_batch:160-213`). Either sleep/backoff when `rows` is empty or return `has_more = false`
    and have the engine sleep up to `poll_wait_ms` with short progressive backoff (e.g., 25 ms →
    `poll_wait_ms`, reset on non-empty batch). Track approximate row byte size in `pair_ct_rows` /
    `poll_batch` (never splitting a `(3, 4)` pair) so `max_bytes` is respected.
  - `engine/runtime.blood`: sleep on empty batches in `run_sql_impl` (`479-482`) while staying
    responsive to `signals` (chunk sleep into short intervals such as 50–100 ms so SIGTERM drains
    promptly).

- [x] **1.2 Throttle lease renewal to a timer**
  - `engine/runtime.blood`: track `last_lease_renew_ms` in the run loop and only invoke
    `renew_lease` when `now_ms - last_lease_renew_ms >= lease_ttl_ms / 3` (clamped to e.g.
    `>= 1_000 ms`), instead of renewing on every poll iteration.

- [x] **1.3 Hold persistent KV handles in long-lived paths + pipeline batch blob writes**
  - `kv/resp.blood`: add `RespKv.put_if_absent_many(mut s, writes: [arteria.cdc.KvWrite])` using
    Blood's `redis.Pipeline` (`redis.Client.exec_pipeline`) to send all `SET key val NX [PX ttl]`
    commands for a batch in one round-trip over the existing connection. Wrap the batch in
    `MULTI`/`EXEC` so a durable (`rocksdb.write_options.sync yes`) server executes all writes in
    one transaction/sync instead of syncing per blob, and rotate endpoints on transport error.
    Extract a shared helper to remove the 6× duplicated
    `ensure` / `std.mem.replace` / `restore_client` / `drop_and_rotate` boilerplate.
  - `engine/kv_backend.blood` & `engine/runtime.blood`: keep one persistent KV handle
    (`RespKv`, `EmbeddedKv`, or `S3Kv`) across the lifetime of `run` / `snapshot` instead of
    opening/closing a new TCP socket or LSM directory per operation, and expose `put_if_absent_many`
    on `KvBackend` (defaulting to a loop for `EmbeddedKv`/`S3Kv` and pipelining for `RespKv`).
    Keep short-lived open/close only for one-shot CLI commands (`status`, `rewind`).
  - `kv/blobd.blood`: stop calling `EmbeddedKv.open(dir)` inside `handle` per HTTP request
    (`18-22`); hold a single open `EmbeddedKv` behind a synchronized handle (or worker channel)
    so concurrent HTTP requests do not fail with `kv.Error.Locked` → HTTP `503`.
  - `hydrate/blood/hydrate.blood`: give `RespBlob` / consumer live loops a persistent `RespKv`
    (with endpoint rotation intact) instead of opening a fresh `redis.Client` on every `get` /
    `get_many` (`115-165`).

- [x] **1.4 Eliminate redundant topic declarations, clones, and retry re-encoding in `engine/runtime.blood`**
  - Cache `declared_topics: Set<str>` across the `run` / `snapshot` session (instead of a fresh
    local `Set` per batch at `runtime.blood:280`), clearing it only when a client error occurs so
    reconnections re-declare cleanly.
  - In `publish_records_retry` (`runtime.blood:322-358`): run `arteria.cdc.prepare_batch` **once**
    before the retry loop (removing both upfront `clone_records` calls at lines 335 & 340), track
    whether KV writes already succeeded so broker retries do not re-encode/re-compress/re-write KV,
    and move `PublishMessage` fields (`for msg in move messages`) into `wire_messages` instead of
    cloning `body`.

---

## Phase 2 — Correctness & Concurrency Fixes (P0/P1)

**Target:** Eliminate silent startup races, lease TOCTOU, C-shim segfault edge cases, and subtle
protocol/CLI inconsistencies.

- [x] **2.1 Fix metrics HTTP server startup race**
  - `engine/main.blood:558-590`: send `server` into `server_ch` **before** calling `fork` (or use
    blocking `recv`), so the forked task cannot lose the race with `try_recv` and silently exit
    without serving `/metrics`.

- [x] **2.2 Make `release_lease` atomic (compare-and-delete)**
  - `kv/resp.blood`: add Lua compare-and-delete (`if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) else return 0 end`).
  - `kv/embedded.blood` & `kv/http_s3.blood`: add `release_lease(key, owner)` (value check under
    single-writer lock for Embedded; check owner + conditional delete / document S3 caveat).
  - `engine/kv_backend.blood` & `engine/runtime.blood:206-223`: wire `KvBackend.release_lease`
    instead of non-atomic `get` + `delete`.

- [x] **2.3 Fix S3 expiry enforcement in `cas`, `renew_lease`, and `put_if_absent`**
  - `kv/http_s3.blood:305-384`: check `obj.expires_ms <= s3_now_ms()` inside `S3Kv.cas` and
    `S3Kv.renew_lease` (matching `S3Kv.get`), treating expired objects as absent/unowned. In
    `put_if_absent`, handle 412 on an expired object safely via `If-Match: <stale_etag>` overwrite
    or explicit check-and-replace.

- [x] **2.4 Make C shim `dlopen`/`dlsym` initialization thread-safe and failure-safe**
  - `plugins/sqlserver/sqlserver_shim.c:49-98` and `plugins/mongodb/mongodb_shim.c:25-89`:
    replace unsynchronized `odbc_tried` / `libs_tried` globals with `pthread_once` and an explicit
    `*_ready` flag set only **after** every `dlsym` succeeds, so a partial symbol lookup failure
    cannot leave `*_tried = 1` with `*_lib != NULL` and segfault on the next call.

- [x] **2.5 Clean up snapshot double-read, `rewind --from-ms`, and `source.kind` validation**
  - `engine/runtime.blood:653-664, 734-745`: have `load_snapshot_state` return
    `(Option<Vec<u8>>, Option<SnapshotState>)` from a single `KvBackend.get` call (removing the
    second read and TOCTOU window).
  - `engine/main.blood:208-272`: either implement timestamp-to-position translation for
    `rewind --from-ms` (e.g., MongoDB `operation_time_ms` / SQL Server `sys.fn_cdc_map_time_to_lsn`)
    or fail explicitly with a clear error instead of silently deleting the checkpoint as if
    `--earliest` were passed.
  - `engine/runtime.blood:133` & `engine/main.blood:233, 501, 662`: match `source.kind` explicitly
    (`"sqlserver"` / `"mongodb"`) and fail on unknown kinds instead of silently defaulting to
    SQL Server.

---

## Phase 3 — Source Plugin Tail Latency & FFI Throughput (P1)

**Target:** Remove the 1s partial-batch stall in MongoDB and stop SQL Server query re-execution on
batches >64 KiB.

- [x] **3.1 Eliminate MongoDB 1-second partial-batch tail stall**
  - `plugins/mongodb/source.blood:58-86`: remove the dead `let _ = max_wait_ms` line, and decouple
    idle wait from batch-gather wait. Once at least 1 event has been collected in `poll_batch`,
    either stop blocking for the full `poll_wait_ms` (e.g. configure a short `maxAwaitTimeMS` like
    `25–50 ms` and loop up to `poll_wait_ms` only while `records.is_empty()`), or drain ready
    events without waiting another second before publishing.
  - `plugins/mongodb/ffi.blood:137-166`: reuse a caller/source-owned scratch buffer in
    `MongoSource` instead of allocating and zeroing a fresh 64 KiB `Bytes.zeroed(65_536)` on every
    event.

- [x] **3.2 Stop SQL Server ODBC query re-execution & per-cell `memset` / per-row `malloc`**
  - `plugins/sqlserver/sqlserver_shim.c`:
    - Either grow an internal shim buffer (or pass a reusable growable buffer / 2-step take API)
      so results >64 KiB never discard the fetched rows and re-execute the SQL query against SQL
      Server.
    - Hoist `CellBuf cb` out of the row loop (`448, 466`) so it is allocated once per query and
      reused across all rows/cells.
    - Remove `memset(chunk, 0, sizeof(chunk))` (`339`) on every cell — rely on `ind` / null
      termination from `SQLGetData`.
    - Pre-reserve `2 * n` bytes in `cell_append_hex` (`269-277`) instead of calling `cell_append`
      per byte.
  - `plugins/sqlserver/ffi.blood:57-92`: reuse the receive buffer on `SqlServerSource` and return
    truncated owned bytes without the extra `std.slice.to_vec` copy (`82`).
  - `plugins/sqlserver/wire.blood` & `pairing.blood`: resolve each column's SQL type to a `@derive(Copy)`
    enum once in `TableLayout` (eliminating up to 20 case-insensitive prefix checks per cell in
    `parse_value:88-126`), and avoid cloning `before`/`after` vectors in `make_record` (`pairing.blood:94-95`)
    and `s.layout` multiple times per batch (`source.blood:191-202`).

---

## Phase 4 — Core & Blood Hydrator Allocation Reduction (P1/P2)

**Target:** Remove duplicate hashing, double header parsing, and unnecessary deep copies on every
event in `core/` and `hydrate/blood/`.

- [x] **4.1 Compute `event_id` once per record & move blob buffers**
  - `core/envelope.blood:197-229` & `core/pipeline.blood:168-188`: add `Envelope.inline_with_id` /
    `Envelope.offload_with_id` (or pass the already-computed `EventId`) so `event_id(record)` is
    not JSON-serialized and SHA-256-hashed twice per record.
  - `core/pipeline.blood:175-180`: move `encoded.bytes` and `encoded.chunks` into `KvWrite`
    instead of `.clone()`ing multi-hundred-KiB buffers.
  - `core/codec.blood:199-211, 290-294`: skip unused per-chunk SHA-256 computation when no
    manifest is needed (or make manifest generation opt-in), and pre-size `Bytes.with_capacity(total)`
    in `decode_chunked`.

- [x] **4.2 Remove double header decode & excessive clones in `hydrate/blood`**
  - `hydrate/blood/hydrate.blood:227-234, 261-311, 399-485`: decode the 45-byte header once and
    pass it to a shared internal body-decompression helper; consume `envelopes`, `plans`, `values`,
    and `results` via `move`/indexed ownership (`std.mem.take` / `for x in move v`) instead of
    cloning every `Envelope`, `Vec<u8>` blob, and `ChangeRecord`.

---

## Phase 5 — .NET Hydrator & Wolverine Hot-Path Cleanup + Deduplication (P1/P2)

**Target:** Eliminate per-message native Zstd context churn, `JsonSerializerOptions` cache thrash,
and triple JSON serialization in .NET consumers, and deduplicate Blood boilerplate.

- [x] **5.1 Reuse Zstd `Decompressor` & parse UTF-8 directly in `Arteria.Cdc.Client`**
  - `hydrate/dotnet/Arteria.Cdc.Client/CdcHydrator.cs:368-426`: pool/reuse `Decompressor` via
    `ThreadLocal<Decompressor>` (or `ConcurrentBag` / `IDisposable` pool) instead of `new Decompressor()`
    per message. Parse `ChangeRecord` directly from `ReadOnlyMemory<byte>` (`raw` UTF-8 bytes) via
    `JsonDocument.Parse(raw)` instead of decoding to UTF-16 `string` first.
  - `CdcHydrator.cs:130-220`: evaluate `ShouldHydrate(env)` once per envelope in `HydrateBatchAsync`
    and `HydrateAsync(IReadOnlyList<...>)`, and route `HydrateBatchAsync` through `FetchManyAsync`
    so transient KV errors are consistently wrapped in `CdcTransientException`.

- [x] **5.2 Fix `JsonSerializerOptions` allocation & triple JSON round-trip**
  - `hydrate/dotnet/Arteria.Cdc.Client/CdcModels.cs:110-122`: cache a static default
    `JsonSerializerOptions` (and avoid cloning `options` on every `DecodeRow<T>` call) so
    `System.Text.Json` keeps its type-metadata cache warm.
  - `hydrate/dotnet/Arteria.Cdc.Wolverine/ArteriaCdcWolverine.cs:119-123, 204-216`:
    - Cache `CdcDeliveryProcessor` on `ArteriaCdcOptions` instead of instantiating per delivery.
    - Write `before`/`after` directly from `ChangeRecord` columns to `Utf8JsonWriter` (or serialize
      the row map once directly into `writer` without the `Dictionary -> JSON -> Deserialize(rowType) -> Serialize(rowType)`
      triple round-trip).
  - `hydrate/dotnet/Arteria.Cdc.Client/CdcConsumer.cs:226`: consider bounded batching / concurrency
    option (leveraging `HydrateBatchAsync`) instead of unbounded `Task.Run` per delivery.

- [x] **5.3 Deduplicate Blood runtime, CLI, and `std` helpers**
  - `engine/runtime.blood`: factor shared loop logic between `run_sql_impl` / `run_mongo_impl`
    and `snapshot_sql_impl` / `snapshot_mongo_impl` (removing the copy-pasted Mongo comment in
    `run_sql_impl:499`).
  - `engine/main.blood`: consolidate `with_kv_{status,rewind,run,snapshot}` and repeated option
    parsing boilerplate.
  - Replace hand-rolled `ascii_lower` (`kv/http_s3.blood:18-25`, `plugins/sqlserver/retention.blood:22-29`)
    with `std.text.ascii_lower_str`; deduplicate `parse_urls` and `now_ms`; bind `let b: [u8] = s`
    once before byte-scanning loops in `plugins/sqlserver/{wire,position,queries}.blood` and
    `kv/http_s3.blood` (per `blood guide perf`).

---

## Verification & Acceptance Gates

After each phase:

1. **Workspace gates (Blood + .NET):**
   ```sh
   blood check
   blood lint
   blood test
   blood build arteria.cdc.main.main
   dotnet test hydrate/dotnet/Arteria.Cdc.slnx
   ```
2. **New unit / regression tests to add:**
   - Phase 1: SQL Server idle backoff test; lease renewal throttling test; `RespKv.put_if_absent_many`
     pipelining + endpoint rotation test; `blobd` concurrent request test (no spurious 503).
   - Phase 2: metrics server startup race regression test; atomic `release_lease` owner-mismatch
     test (does not delete a new owner's lease); S3 expired-object `cas` / `renew_lease` /
     `put_if_absent` tests.
   - Phase 3: SQL Server >64 KiB result set single-execution test; MongoDB partial-batch latency
     test (`< 150 ms` for a partial burst with `poll_wait_ms = 1000`).
   - Phase 5: .NET `HydrateBatchAsync` single `ShouldHydrate` invocation & transient-error wrapping
     tests; `DecodeRow<T>` and Wolverine serialization fidelity tests.
3. **Benchmark targets (re-run B0, B2, B4 via `tests/integration/scripts/run-bench.sh`):**
   - **B0 Idle (30s):** Kvrocks disk writes `< 5 MiB` (down from `1,304 MiB`), Kvrocks `HELLO`
     count `<= 5` (down from `15,788`), `arteria-cdc` avg cores `< 0.01` (down from `0.17`).
   - **B2 Mongo Inline:** E2E write→ACK p95/p99 `< 150 ms` (down from `1,041 ms`).
   - **B4 Always-KV (SQL Server & Mongo):** Kvrocks `HELLO` count `<= 5` (down from `1,444–2,676`),
     batch commit avg `< 30 ms` (down from `305–502 ms`).
