# Sustained Throughput on Multi-Table and Multi-Document Workloads

This note records measured sustained `msg/s` bottlenecks and optimizations for running many SQL
Server CDC tables or many MongoDB collections/documents in one `arteria-cdc` engine process.
Every change preserves the non-negotiable invariants in `AGENTS.md`:

- `core/` stays capability-clean (`caps: []`) and socket-free; FFI stays in `plugins/*/`.
- Offloaded blobs (root and every `:0..:N-1` chunk) are durable (`put_if_absent`) **before** any
  referencing envelope is published.
- Arteria stays `sync = "group"`. Per-table checkpoints advance only for tables whose confirms
  are all code `0` (or `code == 0` overall for shared single-token sources), and checkpoint CAS is
  durable **before** `source.acknowledge` / in-memory cursor advance.
- Checkpoint CAS is always a true per-key compare-and-swap on `expected` bytes (never blind `SET`).
- Lease renewal stays owner-checked Lua with safe-window (`2/3` TTL) fencing; interval renewal
  (`TTL/3`, min `1 s`) still renews on time and every lease guard still fences past the safe deadline.
- SQL Server `(3, 4)` update pairs are never split across batch boundaries; retention gaps fail
  closed (`RetentionGap`).
- Wire/blob contracts are unchanged: 45-byte big-endian header, SHA-256 over uncompressed canonical
  JSON, zstd frame options unchanged (`checksum: true`, `window_log: ONESHOT_WINDOW_LOG`,
  `content_size`), hex inline envelopes, per-event `cdc:v1:blob:<source>:<event_id>` keys, canonical
  key escaping and `ChangeRecord` JSON field layout (`schema` included). `prepare_batch_with_scratch`
  output is tested byte-identical to `prepare_batch`.

## 1. What actually limited sustained `msg/s` (measured root causes)

Stage timers added to the engine (`arteria_cdc_{poll,encode,publish,checkpoint}_seconds` histograms,
plus multi-table `batch_commit_seconds` which was previously never recorded) and live Kvrocks
`INFO commandstats` + host `/proc` CPU sampling isolated four lockstep stalls. None of them were
CPU saturation: at the baseline 300-table drain the engine used ~`0.02–0.06` CPU cores and the broker
~`0.02` CPU cores.

### 1.1 SQL Server re-sorted the remaining backlog on every table poll (largest poll bottleneck)

`poll_changes_sql` ordered by `(start_lsn, seqval, operation)` while `_CT`'s clustered index is
`(start_lsn, command_id, seqval, operation)`. `ORDER BY` did **not** match the index key order, so SQL
Server scanned all remaining rows in the LSN window and **sorted them on every poll of every table**
(when backlog per table is thousands of rows, each tiny `TOP (20)` poll sorted thousands of rows).
Measured standalone ODBC sweep of 300 `TOP (20)` polls:

- Old `ORDER BY`: **~430 ms per 300-table sweep** (~1.44 ms/table, warm or cold).
- Index-aligned `ORDER BY (start_lsn, command_id, seqval, operation)`: **~12.7 ms per 300-table sweep**
  (~0.042 ms/table, once warm).

On live data across 10 tables (with inserts, multi-row and single-row updates, and deletes) we verified
`ROW_NUMBER()` sets ordered by the two `ORDER BY` keys have **0 row-order mismatches** and **0 `(3, 4)`
pair violations**: pairs share `(start_lsn, command_id, seqval)` and differ only in `operation` (`3 < 4`).
`WHERE` cursor predicates and `Position` encoding were left untouched.

### 1.2 Ad-hoc literal SQL recompilation + 64 KiB buffer shrink churn on every poll

- `poll_changes_sql` embedded hex LSN/seqval literals that change on every poll, so SQL Server
  compiled a fresh ad-hoc plan per table per tick and polluted the plan cache (`execution_count = 1`
  per literal string; changing literals added ~200 ms per 300-table sweep on warm benchmarks).
- `query_result_into` / C shim `shrink_result` shrank warm buffers back to **64 KiB** after any result
  over 64 KiB. The next poll paid C `realloc` growth + Blood `Bytes.zeroed` allocation + second FFI
  `result` copy + immediate re-shrink again on every poll.

Fix: `poll_changes_prepared_sql` + `blood_cdc_sqlserver_poll_prepared` in `sqlserver_shim.c` cache one
`SQLPrepareW` statement per capture instance on the `BcdcConn` handle (256-bucket hash cache, freed on
close, evicted/re-prepared on execute error) with 9 `SQLBindParameter` parameters (`TOP (?)` `int`,
binary(10) `max_lsn`/`from_lsn`/`from_seq`, and `? > 0 AND operation > ?` bound to `cursor.operation`).
The 9-parameter template is **byte-identical** in result rows to literal `poll_changes_sql` for both
`operation = 0` and `operation > 0` (verified on live SQL Server). Both main polls and trailing-`3`
follow-up polls use it. Warm buffers up to 16 MiB are retained instead of shrinking to 64 KiB, and
`rows_to_ct_rows_move` + `parse_value_move` move cell strings into `CtRow`/`Value` instead of cloning
each cell string twice more. `TableLayout.key_for` writes PK components straight into one buffer
instead of allocating a `Vec<KeyPart>` and cloning PK values.

### 1.3 300 serial checkpoint CAS round trips and RocksDB WAL fsyncs per tick

`kvrocks.conf` sets `rocksdb.write_options.sync yes`, and each standalone `EVAL` CAS `SET` blocks on a
RocksDB WAL fsync (~1.5–2.2 ms wall time per key). `apply_sql_multi_tick` previously issued one `cas`
per committed table sequentially: **300 sequential `EVAL` CAS calls measured at 669.7 ms per tick**
on live Kvrocks, plus `force = true` lease `PEXPIRE` renewals scattered through the tick and per
position-only table.

Fix: `RespKv.cas_many` / `KvBackend.cas_many` pipelines per-key Lua CAS scripts inside bounded
`MULTI`/`EXEC` transactions (`<=512` ops and `<=4 MiB` estimated bytes per sub-batch — checkpoints are
tiny, so 300 tables fit in **one** RocksDB transaction/WAL sync). Measured directly against Kvrocks:

- 300 sequential `EVAL` CAS: **669.7 ms**
- One pipelined `MULTI` + 300 `EVAL` CAS + `EXEC`: **~5.2 ms** (~130× faster checkpoint writes).

In the live engine, `checkpoint_seconds` average per multi-table tick dropped to **~3 ms**.
`Embedded` overrides `cas_many` under one lock hold; `S3` overrides it with bounded parallel workers
(like `put_if_absent_many`); default service loop preserves behavior for test layers.

Partial-apply / lost-reply safety: `cas_checkpoint_many_verified` retries recoverable KV errors only
within the lease-safe deadline; any `false` CAS results are read back once via budgeted `get` and count
as committed only if the stored bytes already equal the target `value` (e.g. an earlier sub-batch
committed before a transport retry). Only a genuine mismatch fails closed with
`RunError.Checkpoint`. In-memory `states[idx].from` and `acknowledge` advance only **after** verified
durable CAS, for tables whose confirms all succeeded (`confirm_decisions` runs first).

Redundant forced lease renewals (`guard_lease(..., force=true)`) that ran 2–3 times back-to-back per
batch/tick were changed to timer-checked `guard_lease(..., false)` (keeping safe-deadline fencing, and
keeping the forced pre-upload renewal only when a batch actually has blobs to write). Single-table /
Mongo per-batch extra lease fsyncs drop accordingly while lease fencing is unchanged.

### 1.4 Broker `max_inflight` 256 ping-pong and pinned client `max_frame` / window behavior

With broker `max_inflight = 256` and client `max_batch = 256`, even a 6,000-event coalesced
`publish_batch` was chopped into ~24 serial 256-message publish→group-fsync→confirm waves.
`deploy/arteria.toml` now sets `[limits] max_inflight = 16384` so the sliding window keeps many
`max_frame`-bounded frames in flight (measured best around 16k: 32k showed no extra gain and slightly
higher publish time). Engine code improvements alone also speed up publishing at `max_inflight = 256`.

The client pin (`arteria.client` / `arteria.wire`) was bumped from `2049250` to committed upstream
`30fce3960f5a789e97959948f521ee23ca1b3cf9` and later to
`540ae9f1fcf5f0f9bb6d534212a4aefe7701335b` (both on `origin/master`; no copied client sources):

- `Conn.publish_window` splits frames by `session.max_frame` (eliminating a deterministic `TooLarge` →
  reconnect retry storm for batches carrying medium inline envelopes, ~9+ records of ~60 KiB compressed
  hex inside one 1.1 MiB frame on the old pin) and uses a true sliding window `while inflight < window`.
- `write_publish_frame` encodes PUBLISH frames without double-serializing message bodies.
- Client calls now need `tls.Tls` / `std.sys.TlsRoots` (and `Fs`/`Random`) in `needs`; runtime/wrapper
  `needs` rows and test `provide { tls.Disabled, ... }` blocks were updated. `main` already provides
  `tls.awslc.Sys` + `tls.awslc.Live` (`tls.Tls`) and `std.sys.Host` (`TlsRoots`).
- `Client.publish_batch_ref` / `Conn.publish_window_ref` encode borrowed `[Message]` slices directly
  with index frames, so retries reuse the same message bodies without cloning. Runtime `publish_prepared`
  converts once and retries the borrowed slice.
- `Client.declare_topics` pipelines unseen `TopicSpec` declarations in one write, rolls back on a
  broker refusal (while a transport failure stays queued for reconnect replay), and runtime declares
  each tick's unseen topics as a batch before publishing. `Conn.request_pipeline` drains remaining
  replies after an `ERROR` so a refusal cannot desync the connection.
- Reconnect replay pipelines declarations and subscriptions (`request_pipeline`), `Client.poll_keepalive`
  pumps idle connections without blocking, and delivery settlements are generation-bound
  (`ack_many_at`/`ack_bound`, with a stale-tag refusal instead of reusing a tag on a new connection).

### 1.5 CPU/alloc churn in encoding and SQL decoding

- `std.compress.zstd.compress` allocates and zero-fills fresh hash/chain/literal/entropy tables per
  record. `CodecScratch` in `core/codec.blood` (`caps: []` clean) reuses `CompressScratch` and output
  `Vec<u8>` via `compress_with_scratch_into` (byte-identical zstd frames, verified across inline,
  multi-chunk, 70 KiB and 2.1 MB origin-rollover sizes) and borrows JSON bytes as `[u8]` without an
  `of_str` copy. `prepare_batch_with_scratch` also caches topic strings per table per batch instead of
  rebuilding sanitized topics per record, and live run loops hold one `CodecScratch` across ticks.
- SQL per-row/cell string copies reduced (`rows_to_ct_rows_move`, `parse_value_move`, field borrows in
  `SqlServerMultiSource.poll_table` instead of cloning `status`/`descriptor`/`max_lsn`/`min_lsn`, move
  on follow-up rows).
- Scheduler refund units were mismatched: grants were CT rows (`TOP (g.max_events)`), while refunds
  compared against paired record count (`rec_count`); update-heavy tables (`2` CT rows per event)
  accumulated phantom deficit and received lumpy oversized `TOP` grants. `Batch.source_rows` now
  reports consumed CT rows (`limited.len()` after byte fitting) so refunds are in CT-row units.

### 1.6 MongoDB change-stream cursor destruction on every Active/Idle flip (multi-document bottleneck)

`MongoSource.poll_batch` switched `maxAwaitTimeMS` between 50 ms (`Active`) and `poll_wait_ms`
(`Idle`, default 1,000 ms). Because libmongoc fixes `maxAwaitTimeMS` at watch creation, switching
cadence **destroyed and reopened the change stream**: once at poll entry (`watch_await_ms` mismatch),
again mid-poll right after event #1 (flipping `Idle` → `Active`), and again after a 50 ms empty await
inside the loop. Under sustained partial batches that was **2–3 full `aggregate` change-stream
recreations per partial batch**, each discarding libmongoc's already-fetched buffered batch, re-running
`database_watch_pipeline_json` over all configured collection names, and seeking MongoDB's oplog by
resume token.

Fix in `MongoSource`:

- One fixed `maxAwaitTimeMS` per open watch: `watch_poll_await_ms` = `min(poll_wait_ms, 100 ms)`
  (`0` when `max_wait_ms == 0`). Tailable change-stream `getMore` returns as soon as any matching
  document exists, so data reads are **not** delayed; partial batches still publish after the first
  empty `getMore` (<=100 ms tail), and an idle shared cursor issues at most ~10 `getMore`/s (not per
  collection — one database-watch cursor serves all collections).
- Healthy watches are never recreated for cadence changes. Watches still reset/reopen on stream
  errors, `invalidate`/`Stop`, or committed-position mismatch (`watch_position_matches`), so retry
  replay from the committed `from` is unchanged (at-least-once + deterministic `event_id` dedup).
- `watch_options_json` accepts optional `batch_size` (default `0` omits it, preserving existing
  callers/output); `MongoSource` passes `min(max(max_events, 256), 8192)` so server `aggregate` and
  `getMore` pull larger batches instead of libmongoc's small default initial batch. Database-watch
  pipeline JSON is built once and cached on `MongoSource`, `watch_next_json_into_with_err` reuses one
  error buffer per source instead of allocating 512 B per event, and `updateDescription` is only
  re-encoded when `fullDocument` is absent (the only case `normalize_change` uses it).
- `normalize_change` now moves `change.db`, `change.collection` and `change.resume_token` (the
  ~120-byte resume token was previously cloned on every event even though `change` is consumed by
  `move`) and only clones `_id` when both `before` and `after` need it; `batch_size` hint stays
  `min(max(max_events, 256), 8192)` (measured 8,192 vs 32,768 hint gave no throughput difference —
  see §2.3 for the measured server `getMore` ceiling).

Pure helpers `watch_await_ms`/`watch_await_for_cadence`/`watch_cadence_after_poll` remain unchanged.

### 1.7 Config & observability ergonomics

- New stage histograms (`poll_seconds`, `encode_seconds`, `publish_seconds`, `checkpoint_seconds`)
  and multi-table `batch_commit_seconds` recording make future bottlenecks directly measurable from
  `/metrics` without ad-hoc logging.
- `ARTERIA_CDC_MAX_EVENTS`, `ARTERIA_CDC_MAX_BYTES`, `ARTERIA_CDC_POLL_WAIT_MS` environment overrides
  are now wired (`ENV_KEYS` + field annotations) so container deployments can tune batch sizes without
  rewriting TOML. `pipeline.max_events = 0` and `pipeline.max_bytes = 0` are now rejected at config load
  instead of silently idling forever.
- Default `EngineConfig` values (`max_events = 256`, `max_bytes = 4 MiB`, `poll_wait_ms = 1000`) are
  unchanged for compatibility; deployment guidance below shows recommended values by workload.

## 2. Measured sustained results (300 SQL Server tables)

Environment: AMD Ryzen 9 9900X (24 threads), 60 GiB RAM, NVMe btrfs. Lab runs used local Podman
containers **without** cgroup CPU quotas, Arteria `sync = "group"`, Kvrocks `rocksdb.write_options.sync = yes`,
one broker, one engine process, `topic_partitions = 1`, 300 tables with `[[source.tables]]` per-table
checkpoints. Broker `/data` was bind-mounted to host btrfs directories. The exact same locally built
broker binary (`../arteria/arteria`, unchanged; `../arteria` repo not modified) was mounted into every
baseline and optimized broker container, so broker behavior differs only where `max_inflight` is
explicitly stated. Each measurement used a fresh
`source.id` on a **non-depleting preloaded backlog of 6,096,180 rows in `_CT` (~20,320 rows/table)**,
3 s warmup after first publish, then a **15 s steady window** measuring confirmed publishes/sec from
`arteria_cdc_events_published_total` (zero quarantined tables in all runs). Baseline is the untouched
pre-session `./main` binary (`20:15`); optimized is the rebuilt working-tree binary. In the interleaved
runs, baseline and optimized executions alternated on identical settings to cancel host/disk drift.

### 2.1 Interleaved same-configuration A/B (pure code effect)

| Settings (identical for baseline and optimized) | Baseline `main` runs (msg/s) | Optimized runs (msg/s) | Speedup (median) |
| --- | --- | --- | --- |
| Engine defaults `max_events=256, poll_wait_ms=1000`, broker `max_inflight=256` | `665.5` | `41,346.2` | **62.1×** |
| `max_events=6000, poll_wait_ms=25`, broker `max_inflight=256` | `3,199.5`, `3,199.6` | `44,392.9`, `43,994.5` | **13.8×** |
| `max_events=20000, poll_wait_ms=25`, broker `max_inflight=16384` | `9,238.6`, `10,558.6` | `77,867.8`, `76,550.2` | **7.8×** |

At `max_events=6000, poll_wait_ms=25, max_inflight=256`, per-tick stage averages improved to:
`poll ≈ 89 ms`, `encode ≈ 22 ms`, `publish ≈ 20 ms`, `checkpoint CAS ≈ 3 ms`. Before optimization on a
smaller 1.9 M-row backlog `poll` averaged `750 ms`/tick (on the 6.1 M-row backlog baseline it was higher
still: ~`1.9 s`/tick overall), and standalone 300 sequential `EVAL` CAS calls measured `670 ms` against
live Kvrocks. Engine CPU in the optimized `max_events=6000` runs stayed around ~`0.25` cores (baseline
used ~`0.025` cores — idle waiting on SQL sorts and KV fsyncs, not compute-bound).

Higher `max_events` coalesces larger publishes per tick: `max_events = 60000` with broker
`max_inflight = 16384` reached **`115,977 msg/s`** confirmed over the steady window (pre-chunking
baseline at that setting: `19,997.5 msg/s`, ~**5.8×**; baseline still CPU-starved at ~`0.13` cores).
Note higher single-tick sizes beyond ~20k–60k show diminishing returns from single-threaded row decode
and canonical JSON/hex/zstd encode (~`0.4–0.6` engine cores) — see §4 remaining levers.

### 2.2 Official `tests/integration/scripts/bench-300-tables.sh` preload mode (interleaved)

Official script run out of the box (`CDC_BENCH_MODE=preload`, 300 tables × 300 rows = **90,000**
preloaded CDC events, `max_events=6000`, `poll_wait_ms=25`) with broker `deploy/arteria.toml`
(`max_inflight = 16384`, `sync = "group"`) and the same `../arteria/arteria` broker binary for all
runs. Executed strictly interleaved `orig, v4, orig2, v42` on fresh compose stacks (only `max_inflight`
from repo `deploy/arteria.toml` applied; script cleanup verified all 300 topics and per-table
checkpoints for all 90,000 stored messages):

| Run (order executed) | `engineMsgsPerSec` (incl. startup) | `processingWindowMsgsPerSec` (first publish → drain) | `peakMsgsPerSec500ms` |
| --- | --- | --- | --- |
| 1 `orig` (pre-session `./main`) | `5,455.6` (`16.50 s`) | `9,819.0` (`9.17 s`) | `11,881.2` |
| 2 `main-v4` | `10,449.3` (`8.61 s`) | `84,315.4` (`1.07 s`) | `82,726.0` |
| 3 `orig` repeat | `5,454.0` (`16.50 s`) | `9,823.0` (`9.16 s`) | `11,878.8` |
| 4 `main-v4` repeat | `10,392.2` (`8.66 s`) | `80,526.4` (`1.12 s`) | `82,791.2` |

That is **~1.91× end-to-end including fixed engine startup/topic declaration** and **~8.4× higher
confirmed throughput during the active drain window** (`90,000` events drained in ~`1.1 s` instead of
~`9.16 s`), with **~7.0× higher 500 ms peak** (`~82.8k` vs `~11.9k` msg/s). Earlier `base-preload.json`
baseline before `deploy/arteria.toml` `max_inflight` change recorded `5,349.7` / `9,498.8` msg/s.

### 2.3 MongoDB multi-collection results (100 collections, database watch)

Methodology note: closed-loop live `mongosh` insert generators proved unsuitable for clean Mongo
sustained comparisons on this host — a single `mongosh` process caps near ~20k inserts/s, and 4 parallel
`mongosh` producers swung wildly in offered rate (`2.4k` to `252k` inserts/s on identical settings)
because inserting 3–5 M documents and dropping multi-GB databases between runs triggers WiredTiger
checkpoint/eviction sawtooth. So, like SQL §2, we measure **non-depleting preloaded oplog backlog**
with producers OFF: **6,000,000 pre-inserted documents across 100 collections (~200 B payload)**,
start position seeded strictly before the bulk import, fresh `source.id` and fresh broker `/data`
bind-mount per run, 3 s warmup after first publish then **15 s steady windows** from
`arteria_cdc_events_published_total`. All runs were non-depleted (<15% of 6 M consumed) with **0
quarantines** and engines alive at the end. `full_document = updateLookup` (default),
`max_bytes = 4 MiB` unless stated, `inline_max_bytes = 65536`.

Broker `max_inflight` values in this table were applied via regex (`max_inflight = <n>`) on top of
`deploy/arteria.toml` (an earlier ad-hoc `.replace("max_inflight = 256", ...)` script silently left
`16384` once the template already contained `16384`; that script's numbers are excluded below).

| Engine settings (`max_events` / `poll_wait_ms`) | Broker `max_inflight` | Baseline `main` msg/s | Optimized `v4` msg/s | Outcome |
| --- | --- | --- | --- | --- |
| `256` / `1000` (defaults), run 1 | `256` | `24,063.9` | `36,915.1` | **1.53×** |
| `256` / `1000` (defaults), interleaved repeat | `256` | `22,766.8` | `37,956.1` | **1.67×** (~1.6× mean) |
| `2000` / `200` | `16384` | `49,199.8`, `49,466.5` | `53,066.4`, `41,066.5` | Overlapping (~`41k–53k` both) |
| `8000` / `200` (`max_bytes=4 MiB` binding) | `16384` | `53,901.0` | `56,517.5` | `+4.9%` on this seed (`v4` stayed `50.5k–56.5k` across all sessions; `orig` ranged `43.1k–53.9k`) |
| `16000` / `200` with `max_bytes = 16 MiB` | `16384` | `57,599.8` (`me=16000`) | `44,799.8`–`57,599.8` (tick-count quantized) | Same `~45k–58k` band as baseline |

What the numbers show:

- **Default `max_events = 256` improves ~1.6× at identical broker `max_inflight = 256`** (`~37.4k`
  vs `~23.4k` msg/s). Optimized per-batch averages: `poll ≈ 2.3 ms`, `checkpoint ≈ 1.05 ms`,
  `batch_commit ≈ 4.5–4.9 ms` (~`145 batches/s`) vs baseline `batch_commit ≈ 8.5–9.0 ms`
  (~`90–94 batches/s`). Baseline recreates its change stream 2–3 times per partial/cadence-flip batch
  (re-running `aggregate` + oplog seek by resume token) and does more forced lease `PEXPIRE` KV
  writes; removing watch churn and redundant forced lease fsyncs roughly halves per-batch KV work.
- **Beyond ~2,000 events/batch, Mongo single-stream throughput plateaus around `~50k–58k msg/s`**
  for both binaries, dominated by two external serial latencies rather than Blood code:
  1. **mongod `getMore` server CPU and EJSON serialization**: raw server `getMore` probes on the
     preloaded backlog returned `8,192` docs in ~`58 ms` (`~7 µs/doc` on mongod; `30,074` docs in
     ~`200 ms`). Optimized engine `poll_seconds` scales linearly at `~9.4 µs/event` (`52 ms` per
     5,614-doc batch, `148–152 ms` per 16,000-doc batch, `~307 ms` per 32,000-doc batch) and mongod
     itself uses `~0.35–0.43` CPU cores at these rates. Replacing the Blood DOM parser with a
     `std.json.Cursor` zero-DOM prototype (built as a separate A/B binary) produced **no `poll_seconds`
     improvement** (`52.8 ms` vs `52.7 ms` per 5,614-doc batch) — that prototype was reverted, keeping
     only the simple `normalize_change` move cleanups.
  2. **Serial publish + group-fsync / KV commit per batch and `max_inflight` wave lockstep**: when a
     batch of `N` events is split into 256-message client publish frames and `max_inflight` is much
     smaller than `N` (e.g. `max_events = 2,000` over broker `max_inflight = 256` → ~8 unconfirmed
     waves), batch commit spans multiple sequential group-fsync waves and swings with host NVMe/btrfs
     fsync grouping (`20–55 ms` per 2,000-doc batch in A/B runs). Keeping broker `max_inflight >=
     max_events` (e.g. `16,384` with `max_events` `2,000–8,000`) keeps each batch inside one sliding
     publisher window and gives the tightest results (`v4` `~56.5k` msg/s at `me=8000, mi=16384`).
- **`max_bytes = 4 MiB` caps Mongo docs/batch below typical `max_events` `8,000+`**: on these events
  `bytes_seen` is ~`747 B` of libbson canonical EJSON text per document, so `4 MiB` stops batches at
  `~5,614` documents (`ev_per_batch` measured `5,614` at `max_events = 8000`). Raising `max_bytes` to
  `16 MiB` allows full `16,000`-doc batches but did not lift single-stream throughput past the
  `~55k` band because `getMore` server CPU and group-flush commit time scale with batch size. Larger
  Mongo gains need the pipelining/encode/consumer items in §4 (items 1, 3, 7) — especially overlapping
  batch `N+1` `getMore` polling/encode with batch `N` publish/confirm.

## 3. Deployment tuning guide for sustained `msg/s`

1. **SQL Server CDC capture job parameters (source-side ceiling):** SQL Server's default CDC capture
   job (`@maxtrans = 500–1000`, `@maxscans = 10`, `@pollinginterval = 5` unless overridden) limits how
   fast changes appear in `cdc.*_CT` and produces ~1 s pulses. For high-volume multi-table sources:
   - Run `EXEC sys.sp_cdc_change_job @job_type = N'capture', @maxtrans = 10000, @maxscans = 100, @pollinginterval = 1;`
     **in the CDC-enabled database context** (not `msdb`), then **restart the capture job**
     (`msdb.dbo.sp_stop_job` / `sp_start_job`) — an already-running capture process does not pick up
     changed `cdc_jobs` parameters until restarted. On this machine that raised sustained capture
     into `_CT` to **~295,000 rows/s** (4.2 M rows captured in ~14 s).
   - Keep engine CDC retention checks fail-closed; do not shorten CDC retention window without
     accounting for catch-up/replay lag.
2. **Arteria broker `sync` and window:**
   - Keep `sync = "group"` (power-loss durability before `CONFIRM`). Never switch to `"interval"` for
     throughput — it confirms before fsync and violates the CDC durability contract.
   - Set `[limits] max_inflight = 16384` in `deploy/arteria.toml` (now default in the repo config) so
     publisher sliding windows keep dozens of frames in flight. Keep `topic_partitions = 1` for most
     tables (Arteria's own bench showed multi-partition topics reduce `sync = "group"` publish
     throughput ~45–50%); one topic per table preserves isolation, per-table replay and `MapTable`.
3. **Engine `pipeline.max_events` / `poll_wait_ms`:**
   - `[[source.tables]]` SQL Server heavy load: `max_events` `16_384`–`20_000` (coalesces ~16k–20k events
     per tick while keeping ~50–70 CT rows per table per pass), `poll_wait_ms` `25`–`50`. For pure
     backlog catch-up `max_events` `60_000` with `max_bytes` sized accordingly reached ~`116k msg/s`
     in this lab (larger batches shift bottleneck to single-threaded JSON/encode CPU).
   - Why `max_events = 256` hurt multi-table defaults: with 300 ready tables `scheduler_quantum(256, 300)`
     is `1`, granting tiny `TOP (1)` micro-polls per table. Values >= `4_096` avoid `TOP (1)` micro-grants.
   - Use `topic_partitions = 1` (or omit for broker default 1) and keep `inline_max_bytes = 65_536` hybrid
     routing so small rows stay inline (zero KV blob writes) and only large LOBs spill to Kvrocks.
4. **MongoDB many collections:** use `mongo_watch_database = true` (auto-enabled for non-empty
   `[[source.tables]]` collection lists) with one shared database cursor and one shared resume-token
   checkpoint. Fixed `maxAwaitTimeMS` <=100 ms is now internal to `MongoSource` and never recreates
   healthy cursors. Measured starting points for ~200 B documents (`~747 B` EJSON/event):
   - Defaults (`max_events = 256`) are fine up to ~`35k msg/s` on this lab host (~1.6× baseline).
   - For higher sustained single-stream throughput use `max_events` `2_000`–`8_000`, `poll_wait_ms`
     `100`–`200`, and broker `max_inflight >= max_events` (e.g. `16_384`) so a batch fits in one
     unconfirmed publisher window. Note default `max_bytes = 4 MiB` already caps batches at ~`5,600`
     docs of this size; raising `max_events` far above `5,600` has no effect unless `max_bytes` is
     also raised (and past ~`5.6k` docs/batch single-stream throughput plateaus around `~55k msg/s`
     on this lab's mongod + NVMe group-fsync setup — see §2.3 and §4 items 1, 3, 7 for breaking it).

## 4. Remaining optimization opportunities (ranked, not all implemented here)

Measured headroom left after the changes above (baseline/optimized stage timers show `v4` at ~0.2–0.6
engine CPU cores out of 4+ available — still latency/pipeline-structure limited in places):

1. **Publisher micro-gather / budget refill & pipelined stage overlap (P1 for continuous small bursts):**
   - Under bursty sub-`max_events` arrivals, single-table and Mongo loops still publish partial batches
     immediately (measured B1 in prior artifacts averaged ~52–64 events/fsync), and multi-table ticks
     publish the first pass's partial grants without a budget refill pass on hot tables. Adding a
     bounded `batch_gather_ms` (e.g. 5–15 ms) micro-gather loop that threads an **uncommitted in-memory
     poll cursor** separate from `committed_from`/`checkpoint_raw` (committing once after all gathered
     sub-polls confirm + checkpoint CAS, and discarding gathered records on error to re-poll from
     committed checkpoint) raises events/fsync and events/CAS several-fold without weakening durability.
   - Multi-table budget refill within one tick: after fair first pass, re-grant unused refunded budget
     only to tables that filled their previous grant using tracked per-table last polled position
     (merged into `PolledTableBatch` so `ConfirmSpan` counts stay exact).
   - Stage overlap (double buffering): encode/KV blobs of batch N+1 while batch N awaits broker
     confirms, keeping per-table checkpoint commit in strict contiguous order. For multi-table SQL
     (per-table checkpoints/topics) this overlaps cleanly without cross-table LSN coupling.
2. **Client follow-ups (implemented in `../arteria` commit `540ae9f`, pinned here):**
   - Pipelined `DeclareTopic` replay and cold-start `Client.declare_topics` batches (broker collapses
     pipelined declares into at most one `topology.json` write/fsync per `handle_batch`),
     non-blocking `poll_keepalive` for idle loops, borrowed `publish_batch_ref` without body copies,
     and generation-bound `ack_at`/`ack_many_at` settlements are now used by the pinned client;
     `declare_topic_if_needed` was replaced by `declare_topics_if_needed` before publish.
3. **Encode CPU parallelism and single-pass JSON writers (`core/` pure + `engine/` fan-out):**
   - `encode_seconds` is ~22 ms per ~6k records and ~74–224 ms per ~20k–60k records (canonical
     `ChangeRecord` `std.json.encode` 2-pass + UTF-8 scan, `schema` deep-cloned per row in `schema_for`,
     `EventIdentity` JSON + clones per `event_id`, hex envelope string + `std.json.encode` of envelope
     + `of_str` copy). Byte-identical single-pass writers into reusable `Bytes` with pre-encoded
     per-table `schema` JSON fragments and precomputed `pk_indices` remove most per-record string/Vec
     allocations without touching wire bytes (must pass byte-parity tests across all `Value`/`Op`/
     `Position` variants and `CdcModels.cs` cross-language fidelity).
   - `engine/` (already provides `PoolTasks` in `main`) can encode disjoint record chunks in parallel
     tasks (each with its own `CodecScratch`), concatenating `PreparedBatch` parts in original order
     so `ConfirmSpan` offsets and per-table message order stay exact; keep `core/` itself `caps: []`
     by accepting per-worker `CodecScratch` parameters from `engine`.
4. **SQL Server ODBC multi-connection sharding or multi-result T-SQL batches & decode fusion:**
   - Standalone ODBC tests on 1 connection scaled from ~13.7k to ~76k CT rows/s with 8 parallel
     connections for unindexed-order queries (now much faster with index-aligned prepared queries on
     1 connection). For 1000+ tables or very wide rows, sharding disjoint table slices across `K`
     (e.g. 4–8) worker-owned `SqlServerMultiSource`/`OdbcSys` connections (never sharing one
     `BcdcConn` across threads concurrently; each table stays on one fixed worker handle so per-table
     `pending` `(3, 4)` carry-over and `acknowledge` order are preserved) overlaps ODBC fetch with
     encode/publish on other workers. Alternatively `SQLMoreResults` multi-statement batches of
     16–32 tables per `SQLExecDirect` cut socket round trips on one handle (each result set keeps
     its own schema so heterogeneous `_CT` columns need no `UNION ALL` type alignment — verify
     multi-result decode in `sqlserver_shim.c` and keep per-group size bounded for query timeouts).
   - Fused `CDC1` slice → `CtRow` decoder in Blood that skips `decode_result` column-name `str`
     allocations and `ResultSet` `Vec<Vec<Option<str>>>` matrix and reads directly from `scratch`
     bytes into `CtRow`/`Value` (parses ints from bytes, LSNs into 20-char SSO `str`) removes another
     full string + Vec allocation per cell. Prepared per-table `types` / cached column layout avoids
     repeating `SQLDescribeCol` per execute in the C shim.
5. **Broker group-flush `sync_all` task fan-out (`../arteria/broker/fsio.blood`):**
   `sync_all` forks up to 64 parallel tasks via `std.tasks.run_workers` for every multi-FD group flush;
   benchmark small FD counts (`2..=16`) running sequentially on the flusher thread vs a persistent
   small fsync worker pool to avoid per-flush scope/task allocation. Also `publish_one` glob ACL check
   per message can be memoized per `(token, topic_index)` on broker. Keep these in `../arteria` with
   `sync = "group"` semantics unchanged.
6. **Blob offload (`kv/resp.blood` / `Embedded` / `S3`) for `Always-KV` and hybrid LOB-heavy loads:**
   - `RespKv.put_if_absent_many` currently uses `RESP_MANY_MAX_WRITES = 64` sequential sub-batches and
     `.Bytes(std.slice.to_vec(w.value))` (copies each blob buffer twice: once into `Arg`, once into
     pipeline wire buffer) and wraps `MULTI`/`EXEC` (cross-slot illegal on Redis Cluster; plain
     pipelined `SET NX PX` has identical per-key atomicity and idempotent retry semantics and drops
     `QUEUED` replies). Raising count cap to `512` (keeping 4 MiB byte cap) and sending multiple
     bounded sub-batches in one pipelined flush (under `max_pipeline_rx_bytes`) plus a borrowed-slice
     `Pipeline` setter in `pkg/redis` cuts multi-thousand-blob tick KV latency 3–10×. Use a separate
     small control `RespKv` connection for lease/checkpoint CAS so big blob uploads never block
     lease renewals or checkpoint commits on one `Mutex<RespKv>`.
   - `EmbeddedKv`: `store_value` writes expiry sidecar and value as **two** separate `Stable` fsyncs
     (`db.put` then `db.delete`+`db.put` even for non-TTL checkpoints -> 2 fsyncs per CAS), reads the
     full blob value on `put_if_absent` existence checks, and runs full `compact()` + `blob_gc(1)` +
     full TTL scan synchronously under the store mutex every 30 s on foreground KV calls (including
     lease renewals!). Switch sidecar+value to one `kv.WriteBatch` (`write_batch` -> 1 `Stable` fsync
     atomically — stronger than two separate writes), `cas_many` into one `WriteBatch` per tick,
     `s.db.contains` for existence checks without materializing blobs, and move maintenance off the
     foreground request lock (bounded cursor sweeps, `blob_gc` dead-byte threshold ~30–50% instead of 1%).
   - `S3Kv.cas` and `renew_lease` do `GET` + conditional `PUT` (2 HTTP RTTs each); cache ETags from
     `GET`/`PUT` responses to do conditional `PUT If-Match` in 1 RTT (with 412 re-GET fallback), cache
     daily SigV4 signing key instead of 4 HMAC derivations per request (and pre-lowercase header names
     before sorting), and prefer splitting high-frequency checkpoint/lease metadata off S3 onto
     local embedded/RESP KV (keep blob keys in S3; keep `x-amz-meta-cdc-expires` and `If-None-Match`/
     `If-Match` contracts unchanged).
7. **MongoDB pipeline overlap, batch FFI and snapshot scale (important for many documents / large backfills):**
   - *Measured dead-end avoided:* replacing Blood's `parse_relaxed_event` DOM parse + re-encode with a
     `std.json.Cursor` top-level raw-slice scanner (zero Blood DOM on outer event, parity-tested against
     the DOM parser on libbson EJSON) produced **no `poll_seconds` improvement** in live preloaded A/B
     (`~52.7 ms` per 5.6k-doc batch both ways). `poll_seconds` is dominated by **mongod server `getMore`
     execution (~7 µs/doc server CPU)** and libbson C EJSON serialization, not Blood DOM traversal.
   - Highest-leverage structural change to break the `~55k msg/s` Mongo single-stream plateau: **overlap
     change-stream `getMore` polling with encode/publish/commit**. Today one thread alternates `poll`
     (`~150 ms` per 16k docs waiting on mongod `getMore`) and publish+checkpoint (`~130–260 ms` per
     16k). A background poller task owning the `MongoSys` client/stream (capabilities stay in plugin
     boundary) pushing bounded batches of parsed `ChangeRecord` batches into a bounded channel (cap
     e.g. 2–4 batches) lets main thread encode/publish/commit batch N while poller fetches N+1. Keep
     checkpoint commits strictly contiguous in consumed order after `confirm_decisions`, discard
     uncommitted buffered records on error/lease loss and resume from committed KV checkpoint so
     at-least-once + deterministic `event_id` dedup and lease fencing stay unchanged. (For SQL
     multi-table, stage overlap on `apply_sql_multi_tick` similarly overlaps next tick's ODBC polls
     with current tick's publish/commit.)
   - Smaller C-side win: C `watch_next` batch FFI that drains libmongoc's already-buffered cursor batch
     in one FFI call per batch (returning length-prefixed EJSON frames in one reused byte buffer)
     instead of 1 FFI call + `bson_as_canonical_extended_json` malloc/free per document; if combined
     with `bson_iter` extraction of `documentKey._id`/`ns`/`operationType` and EJSON-serializing only
     `fullDocument` sub-BSON, verify `Value` EJSON parity and measure against the mongod `getMore` CPU
     floor above before keeping.
   - Snapshot:
     - Mongo keyset filter uses `$expr` `$gt` on `_id`, which cannot use `_id` index bounds -> `COLLSCAN`
       per page (O(N²/page_size) server work). Use `_id` range bound (`{"_id":{"$gt":...}}` with `$expr`
       fallback or `$and` for mixed-type `_id` safety — verify mixed `_id` types in tests).
     - `command_json_checked` (`ffi.blood`) re-executes `mongoc_client_command_simple` **a second time**
       on MongoDB whenever page reply exceeds 64 KiB (`rc == 2` throws away serialized JSON in C).
       Retain `pending_json` on `BcdcMongo` like `BcdcMongoWatch` already does and add a
       `command_result` FFI copy-out (no re-query).
     - Mongo snapshot pages parse whole reply DOM twice plus every document DOM a third time and
       encode `_id` per doc; parse once with `Cursor`/`Value` and read `_id` from existing doc view.
     - Multi-table/multi-collection `snapshot` opens a new ODBC/Mongo client and acquires/releases the
       source lease **per table/collection** and uses `max_events` (default 256) as page size. Share one
       lease and source handles across a bounded worker pool (one table scan at a time per connection;
       pages of one table sequential; worker-sticky publisher clients to preserve per-topic page
       order), separate `snapshot_page_size`/`snapshot_max_bytes` config, and for Mongo DB-wide snapshot
       use one shared `T0` `atClusterTime` across collections with one shared start checkpoint (avoids
       hours-wide cross-collection watermark skew). Also `mongo_watch_database = true` with empty
       `[[source.tables]]` currently snapshots only fallback `mongo_collection` — discover collections
       via `listCollections` (non-system) before snapshot.
8. **Consumer sustained msg/s (.NET `CdcConsumer` / Wolverine & Blood `live.blood`):**
   Producer throughput is easy to starve downstream if consumers cap around a few thousand msg/s:
   - Prior repo B5 artifacts measured **27k msg/s (1 consumer) / 47k (2) / 85k (4)** via the benchmark
     harness's batched loop (`HydrateBatchAsync` MGET batching + client batched ACKs), but the shipped
     .NET `CdcConsumer` still spawns per-delivery `Task.Run` + single-envelope `HydrateAsync` KV GET/MGET
     per delivery (`HydrateBatchResultsAsync` is the right per-envelope-aligned API for batching —
     `HydrateBatchAsync` compacts skipped items and would misalign indices when a filter is set).
     Add a bounded channel + worker batch loop to `CdcConsumer` (single FIFO worker for `Mode.Ordered`
     to avoid `SemaphoreSlim` non-FIFO `Task.Run` races; bounded batch workers for `Shared` gathering
     ~64 items per 1–2 ms window -> `HydrateBatchResultsAsync`, mapping `Skipped`→ACK without KV and
     missing blob/hash mismatch/transient KV → configured NACK/dead-letter policy, never ACK on missing
     blob/hash mismatch; settle on originating connection via `AckOnAsync`/`NackOnAsync` batched ACKs).
     Remove `Unwrap().ToArray()` double copy (decompress into rented/pre-sized span) and pooled chunk
     concatenation in `CdcHydrator`.
   - Wolverine CDC `TransformAsync` still does hydrate → row dictionary → JSON bytes → Wolverine
     deserialize round-trip per delivery; pass materialized `CdcChange<T>` through an envelope hook or
     serialize `Value`s directly to `Utf8JsonWriter` once without `Dictionary` boxing and cache
     `JsonSerializerOptions`.
   - Blood `CdcConsumer.run_batch` hydrates in batch (`get_many`/MGET) but settles ACKs one tag at a time
     (`client.ack(tag)`); batch `Ack`/`SkippedAck` tags via `client.ack_many` (or generation-safe
     `ack_many_at` after a future client pin bump), never mixing retry/DLQ tags into ACK batches.
9. **Benchmark harness validity (measure the engine, not `podman exec` spawners):**
   - `run-bench.sh` B2/B3/B4 `msgs/s` divides by `DB insert + drain wall` where `wait_for_drain` spawns
     `arteria ctl` + Python on each poll and sleeps fixed `0.5 s` -> B2 reports ~600–1,270 msg/s while
     actual engine `batch_commit` work is ~30–40 ms total (`tables.md` `Write msgs/s` is really DB
     insert rate). B6 spawns a fresh `sqlcmd`/`mongosh` per 500 rows and scrapes `/metrics` per loop
     (~3.8k SQL rows/s, ~1.97k Mongo docs/s producer ceiling — B6 Mongo peaked at 244 backlog vs 5,000
     cap, so B6 measured the spawner, not engine capacity). B1 sleeps fixed 100 ms after insert work
     (`500 msg/s` target delivered ~303–333 msg/s). Use persistent driver connections (`SqlConnection`/
     `SqlBulkCopy` or C# harness / `pymongo`-equivalent) with absolute-tick pacing or closed-loop
     saturation verified by sustained non-zero backlog at cap, and `/metrics`-based drain polling
     every 25–50 ms with deadline sleep. Report DB insert rate, engine active publish rate and
     consumer hydrated rate separately, run `--runs 3` and record binary SHA-256 + git rev/dirty state
     and effective `max_events`/`max_bytes`/`poll_wait_ms` and broker `max_inflight`.
   - `bench-300-tables.sh` sustained mode's `bench_round` runs 300 dynamic `sp_executesql` statements
     with no outer transaction (`300` autocommit log flushes per round) and each `INSERT ... SELECT TOP
     (...) ROW_NUMBER() OVER (...) FROM sys.all_objects a CROSS JOIN sys.all_objects b` scans system
     catalog views per table (~1.2 s per 9k rows on this machine). Preload mode avoids per-round
     process spawns, so preloaded backlog drain (like §2) is the clean way to measure engine ceiling.

## 5. Verification performed

- `blood check`, `blood test` (**159** workspace tests passing, including new byte-parity tests for
  `CodecScratch`/`prepare_batch_with_scratch` across inline/chunked/large/rollover payloads and topic
  cache, `rows_to_ct_rows_move`/`parse_value_move` parity, `key_for` direct vs `KeyPart` canonical parity,
  `RespKv.cas_many` pipelining/CRLF binary framing/512+ chunking/empty input/`EXEC` error rotation,
  `cas_checkpoint_many_verified` conflict vs already-equal retry resolution, and position-only
  `apply_polled_batch` checkpoint commit without publishing), `blood lint` on changed `.blood` files
  (`0 lint findings`, no new warnings or unused-needs advice; C shim compiles clean with
  `-std=c11 -Wall -Wextra`).
- Live standalone ODBC/C probe on SQL Server 2022 (FreeTDS): verified 9-parameter prepared template
  returns byte-identical rows to literal `poll_changes_sql` for `operation = 0` and `operation > 0`,
  and index-aligned `ORDER BY` produces 0 row-order mismatches and 0 `(3, 4)` pair violations across
  multi-statement transactions with inserts, updates and deletes.
- Live Kvrocks RESP test: verified `MULTI` + per-key CAS `EVAL` scripts + `EXEC` executes all per-key
  Lua CAS scripts atomically per key and coalesces RocksDB WAL sync into one transaction.

- **Strict independent Python multi-table/multi-collection verifier** (custom RESP Arteria client and
  Redis client written independently of the engine/hydration code, running broker + Kvrocks + engine
  containers on isolated networks; ran on the final rebuilt optimized binary):
  - **SQL Server 12-table exact sequence check: PASS.** 12 CDC-enabled tables receiving a mix of
    multi-row transactions (40 inserts in one transaction), single-row updates (which generate `(3,4)`
    before/after CT rows) and deletes (59 logical events and 70 `_CT` rows per table, plus 5 extra
    boundary-case inserts on table 0 → 845 `_CT` rows and 713 logical change records). Engine published exactly `713` events (0 duplicates, 0 missing; 677 inline,
    36 offloaded refs — 220k/600k-character `nvarchar(max)` strings compressed above threshold into
    multi-chunk `:0..:N-1` refs). Python client consumed from topics and verified, for every table, the
    **exact expected ordered sequence of `(op, id)` pairs**, `before`/`after` values including large
    strings and chunk-boundary Unicode, canonical key format `id=i:<id>`, 45-byte header + SHA-256 over
    uncompressed canonical JSON (verified against Python `hashlib.sha256` independently of the engine),
    root ref + all chunk presence (`get` from Kvrocks), no extra trailing deliveries after a quiet
    drain window, and durable per-table checkpoints present in Kvrocks for all 12 tables matching
    expected progress. Expected `(3,4)` pairing was implicitly verified because every `u` record
    carried both expected `before` and `after` values and every `c`/`d` had `None` on the absent side.
  - **MongoDB 24-collection database-watch check: PASS.** Database watch with 24 collection entries
    (`mongo_watch_database = true`): 984 expected data records across `m00..m23` (inserts, updates,
    deletes, 120–150 KB large documents chunked into KV refs). Verified exact per-collection record
    counts and event counts, zero duplicate `event_id`s and zero extra deliveries after a quiet window,
    converged final document state per collection matching expected surviving documents (`v` values),
    SHA-256 integrity on every ref root/chunk, non-watched collection (`unwatched_extra`) insert + index
    churn emitting zero records onto watched topics and causing zero extra `events_published_total`,
    and trailing watched insert advancing the shared Mongo KV checkpoint with engine still healthy and
    0 quarantines. (Note on `Skip` DDL events: `createIndexes`/`dropIndexes`/`modify` require
    `showExpandedEvents: true` on `$changeStream`, which the engine pipeline does not enable, so MongoDB
    does not emit them to the engine — verified directly with a raw change-stream probe on MongoDB 8.2;
    position-only checkpoint commit in `apply_polled_batch` is covered by a dedicated unit test.)
- **Official C# field-for-field fidelity script (`tests/integration/scripts/run-fidelity.sh`)** on a
  fresh isolated compose stack (`cdc-fid-v4`, Mongo 8.2, SQL Server 2022, Kvrocks, repo `deploy/arteria.toml`
  with `max_inflight = 16384`, final optimized `main-v4` binary): **PASSED** (`Data fidelity test passed`,
  C# hydration test `Failed: 0, Passed: 1`, covering SQL Server and MongoDB snapshots + live CDC through
  Arteria + Kvrocks into the .NET `Arteria.Cdc.Client` consumer). (When bind-mounting a host-built binary
  into `localhost/arteria-cdc:local` on this SELinux host, pass `--security-opt label=disable` or `:z` on
  the binary volume; otherwise SELinux denies entrypoint exec and `podman` exits `139` with empty logs.)
- **Pre-existing UTF-16 chunk-boundary NUL corruption found and fixed in `sqlserver_shim.c`:**
  Our independent SQL verifier caught spurious `U+0000` characters inside long strings (`220,000`
  chars came back as `220,107` bytes). Root cause in `fetch_cell` (`sqlserver_shim.c`): for
  `SQL_C_WCHAR`, `SQLGetData` was called with `BufferLength = 4096` bytes; on truncated reads
  (`SQL_SUCCESS_WITH_INFO`) FreeTDS writes **4,094 data bytes (2,047 UTF-16 code units) + a 2-byte NUL
  terminator** into that 4,096-byte buffer, while HEAD clamped `ind` (which FreeTDS reports as `4096`
  or TDS remaining length) to `4096`, including the 2-byte terminator as data on every chunk. Fix
  reserves `4` bytes for `chunk` bookkeeping (`data_cap = sizeof(chunk) - 4 = 4094` data bytes on
  `SQL_SUCCESS_WITH_INFO`, `min(ind, data_cap)` on `SQL_SUCCESS`). Verified with a live FreeTDS + SQL
  Server 2022 C regression harness calling `blood_cdc_sqlserver_query` on exact lengths `2046, 2047,
  2048, 2049, 4094, 4095, 4096, 220000`, emoji surrogate pairs straddling positions `2045..2048`, and
  `VARBINARY(MAX)` hex round-trips: **HEAD `10/37` passed (27 failed with injected NULs); fixed shim
  `37/37` passed**. Pre-image rows (`operation = 3`) and post-image rows (`operation = 4`) both benefit,
  and `verify_multi.py` verified `before`/`after` values on all updates.
