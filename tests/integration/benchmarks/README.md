# Integration benchmarks

Baseline benchmark tooling for `testing-plan.md` section 6. It runs against the existing
Podman Compose stack in `deploy/compose/docker-compose.yml` and does not modify the integration
smoke script or any engine/source code.

## Scripts and harness

- `scripts/sample-cgroup.sh` — cgroup v2 sampler for Podman containers. Resolves each
  container's cgroup from its init PID (`podman inspect --format '{{.State.Pid}}'`) via
  `/proc/<pid>/cgroup`, then samples `cpu.stat` (`usage_usec`, `user_usec`, `system_usec`),
  `memory.current`, `memory.peak`, `memory.stat` (`anon`, `file`), `io.stat`
  (`rbytes`, `wbytes`), and summed `VmRSS`/`Threads` across `cgroup.procs`. Default interval is
  200 ms; `--duration 0` samples until SIGTERM/SIGINT.
- `scripts/run-bench.sh` — benchmark runner with B0–B6, host metadata, warmup exclusion,
  cgroup quota application, optional C# hydrated consumer E2E metrics, Prometheus engine and
  broker metric snapshots, Kvrocks `INFO` snapshots, cgroup summaries and report generation.
- `scripts/bench-mixed.py` — deterministic mixed-tier workload generator used by B1/B3 for both
  SQL Server and MongoDB. It seeds high-entropy hex payloads (Tier S = 1,024 chars / ~1 KiB,
  Tier M = 196,608 chars / ~192 KiB uncompressed and >64 KiB compressed, Tier L = 1,048,576
  chars / ~1 MiB uncompressed and chunked) and assigns tiers deterministically with
  `(event_index * 37) % 100`.
- `../harness/CdcBenchHarness.csproj` — small .NET 10 console harness referencing the sibling
  generic client `../../../../arteria/client/dotnet/Arteria.Client.CSharp` and
  `../../../hydrate/dotnet/Arteria.Cdc.Client`. It has two modes:
  - `publish` — for B5, declares a fresh subscription on a per-phase topic, writes real 45-byte
    header/zstd/SHA-256 blob roots and chunk keys to Kvrocks, and publishes real wire-format CDC
    envelopes with inline (80%), single-ref (15%) and 3-chunk (5%) compact payloads while no
    consumer is attached.
  - `consume` — attaches an `Arteria.Cdc.Client` hydrated consumer using
    `CdcHydrator.HydrateBatchAsync` (one MGET per delivery batch for all roots/chunks, zero KV
    calls for inline), ACKs deliveries, and records per-event DB/publish timestamp -> hydrated
    ACK latency, unique/duplicate/failed counts, `cdc_blob_missing_total`, MGET/GET call counts
    (via a counting `ICdcBlobStore` wrapper), process CPU seconds, sampled peak RSS/VmHWM and
    thread peak. The harness is built into the temporary benchmark directory on each run; cached
    NuGet packages `StackExchange.Redis 2.8.16` and `ZstdSharp.Port 0.7.3` are used.

## Implemented scenarios

| Scenario | Status | What it measures |
| --- | --- | --- |
| **B0: Idle baseline** | Implemented | Samples CPU, RSS (`VmRSS` and `memory.current`), anon/file memory, IO bytes and threads for `mssql`, `mongo`, `kvrocks`, `arteria`, `arteria-cdc` and `arteria-cdc-mongo` over a configurable idle window (default 30 s; 2 s with `--quick`). |
| **B1: Steady realistic mix** | Implemented for SQL Server and MongoDB, with E2E consumer | Paced inserts at a configurable rate and duration (default 500 msg/s for 60 s; 50 msg/s for 2 s with `--quick`) using the 85% Tier S / 12% Tier M / 3% Tier L mix. SQL Server writes the high-entropy payload into `dbo.Orders.metadata_json`; MongoDB writes a `payload` field on `orders` documents. Records target vs achieved write rate, wall/write/drain time, msgs/s, engine counters and batch-commit quantiles, routing invariants (Tier S inline, Tier M+L offloaded refs, Tier L chunk keys), plus hydrated consumer E2E msgs/s and latency p50/p95/p99. |
| **B2: Max throughput — small inline** | Implemented for SQL Server and MongoDB, with E2E consumer | Bulk-inserts configurable small rows/documents (default 1,000 each; 100 with `--quick`), waits for the engine's `arteria_cdc_events_published_total` delta and the corresponding Arteria topic message count to reach the inserted count, then reports wall/write/drain time, msgs/s, engine counters and batch-commit histogram quantiles, per-container cgroup CPU/RSS/IO/threads, and hydrated consumer E2E msgs/s and latency p50/p95/p99. Uses the compose stack's hybrid config (`inline_max_bytes = 65536`). |
| **B3: Max throughput — hybrid mixed** | Implemented for SQL Server and MongoDB, with E2E consumer | Bulk-inserts the 80% Tier S / 15% Tier M / 5% Tier L mix using `--rows`/`--docs` counts (default 1,000 each; 100 with `--quick`), reusing the B1 payload generator and the B2 drain/metrics flow. Verifies the same inline/offloaded/chunk routing invariants and reports peak throughput, raw/compressed MB/s, engine metrics, cgroup resources, and hydrated consumer E2E msgs/s and latency p50/p95/p99. |
| **B4: Max throughput — always-KV** | Implemented for SQL Server and MongoDB, with E2E consumer | Runs the same small bulk load with `ARTERIA_CDC_INLINE_MAX_BYTES=0` and asserts all inserted events are offloaded (`events_offloaded_total` advances, `events_inline_total` stays unchanged). Run separately from B1/B2/B3/B6 because the stack's inline threshold is fixed at startup. Includes the same E2E consumer metrics. |
| **B5: Consumer backlog drain** | Implemented for SQL Server and MongoDB | Publishes a configurable offline backlog (default 50,000; 500 with `--quick`) on a fresh per-phase topic/subscription with 1, 2 and 4 `Arteria.Cdc.Client` hydrated consumers (configurable via `--b5-consumers`). Consumers use a start barrier so all attach together and coalesce ref/chunk hydration into batched MGETs. Asserts every backlog event was uniquely ACKed, no consumer failed, and `cdc_blob_missing_total` stayed zero; records max drain msgs/s, per-consumer/average CPU, RSS peak sum/max, KV GET/MGET call counts, publish time/rate and publish->ACK latency p50/p95/p99. |
| **B6: Sustained/saturation stress** | Implemented for SQL Server and MongoDB, with E2E consumer | Continuously writes small inline rows/documents for a configurable duration (default **300s / 5 min**), optionally paced at `--stress-rate` msg/s (default `0` = unthrottled saturation), with a closed-loop `--stress-max-backlog` cap (default 5000 events) so the producer saturates CDC→Arteria without unbounded queue growth. Samples engine/topic progress per `--stress-window` (default 5s), drains, and reports inserted events, sustained end-to-end msgs/s, window p50/p95/p99/min/max, backlog at stress end, peak observed backlog, resource usage, E2E hydrated metrics, and writes a `stress-b6-<source>-<run>.json` time-series file. |

### Warmup exclusion, quotas and E2E details

- **Warmup:** B1–B4 drain `--warmup N` events (default 2,000; 20 with `--quick`; `0` disables)
  before taking the measured phase snapshots. B1/B3 warmups use the same mixed-tier generator;
  B2/B4 warmups use small inline inserts (offloaded for B4). B5 performs one excluded warmup
  publish+drain per source/run on its own throwaway topic. Warmup is excluded from all reported
  throughput, resource, telemetry and latency numbers. `--quick` defaults to 20 warmup events.
- **Cgroup quotas:** After `podman compose up --wait`, the runner applies the planned cgroup v2
  caps via `podman update --cpus <N> --memory <MiB>m <container>`:
  `arteria` 6 CPU/2048 MiB, `kvrocks` 4/2048, `arteria-cdc` and `arteria-cdc-mongo` 4/1024,
  `mssql` and `mongo` 4/4096. Override with repeatable `--quota service=cpus:mem_mib` or
  `CDC_BENCH_QUOTA_SPECS=service=cpus:mem_mib,...`; disable with `--no-quotas` /
  `CDC_BENCH_QUOTAS=0`. The requested caps, applied boolean, any error, and inspected effective
  NanoCpus/Memory are recorded under `config.quotas`/top-level `quotas` in `results.json` and on
  the Environment section of `tables.md`. Failed updates are reported but do not abort the run
  (check `quotas.all_applied`).
- **E2E consumer (B1–B4, B6):** Enabled by default (`--no-e2e` / `CDC_BENCH_E2E=0` disables). The
  harness attaches before the measured write and hydrates every event, with configurable
  `--consumer-batch` (64; 32 quick), `--consumer-credit` (256; 64 quick so small quick
  backlogs are shared across 2/4 consumers before the backlog drains), and
  `--consumer-window-ms` (2).
  Because a new Arteria subscription starts at the earliest offset, B1–B4 use a per-source
  shared subscription for the benchmark run and a short pre-drain consumer to ACK and discard
  any prior topic history and warmup events before the measured consumer attaches; only the
  measured events are counted. The payload carries no database transaction commit timestamp, so
  E2E latency is measured from the row/document write timestamp written by the benchmark
  (`updated_at` in SQL Server, `updatedAt` in MongoDB) to the hydrated ACK. This is a per-event
  write-time proxy and is documented in `tables.md`.
- **B5 backlog scope:** B5 publishes synthetic wire-format CDC envelopes directly to Arteria +
  Kvrocks to isolate consumer backlog drain (including MGET batching, hydration, ACK and
  consumer CPU/RSS) from source database/engine production cost; B1–B4 cover the actual
  DB -> plugin -> engine path. B5 uses its own fresh topic/subscription per consumer-count run
  so earlier engine events cannot leak into the backlog or its drain assertions.

### Telemetry

Every phase snapshots:

- engine `/metrics` on `CDC_SQL_METRICS_PORT` / `CDC_MONGO_METRICS_PORT`;
- Arteria broker `/metrics` on the published admin port `CDC_ARTERIA_ADMIN_PORT` (open,
  unauthenticated in the broker): `arteria_published_total`, topic message gauges,
  `arteria_fsync_seconds` and `arteria_settle_seconds` deltas/quantiles;
- Kvrocks `INFO all` via `podman exec <kvrocks> redis-cli -p 6666 INFO all`: memory
  (`used_memory_rss`), commandstats (calls/usec), keyspace hits/misses and raw INFO fields.
  Kvrocks 2.11 leaves INFO keyspace/`DBSIZE` at 0, so the runner also records an actual key count
  from `redis-cli --scan` (`cdc_bench_keys`) in the same snapshot.

The 1 MiB Tier L hex payloads exceed SQL Server's default `max text repl size` for CDC tables;
when B1/B3 run against SQL Server the runner sets `sp_configure 'max text repl size', -1` on the
live test database so the inserts are accepted.

## Usage

```sh
# Default run: B0 (30 s idle) + B2 SQL Server 1000 rows + B2 MongoDB 1000 docs, 1 run
tests/integration/scripts/run-bench.sh

# Small smoke run (B0 2 s + B2 100 rows/docs; 20 warmup events; add b1/b3/b5 as needed)
tests/integration/scripts/run-bench.sh --quick

# B1 steady mix at 500 msg/s for 60 s, both sources
tests/integration/scripts/run-bench.sh --scenarios b1 --mix-rate 500 --mix-duration 60

# Quick B1/B3 mixed smoke, one source
tests/integration/scripts/run-bench.sh --quick --scenarios b1,b3 --sources mssql

# Three-run benchmark, SQL Server only
tests/integration/scripts/run-bench.sh --runs 3 --sources mssql --rows 5000

# B5 consumer backlog drain quick smoke (1/2 consumers, 500 backlog)
tests/integration/scripts/run-bench.sh --quick --scenarios b5 --sources mssql --b5-consumers 1,2

# B5 with full planned 1/2/4 consumers and 50,000 offline backlog per source
tests/integration/scripts/run-bench.sh --scenarios b5 --backlog 50000 --warmup 2000

# Full B6 sustained/saturation stress: 5 min default, unthrottled with bounded backlog
tests/integration/scripts/run-bench.sh --scenarios b6

# B6 paced sustained stress at 1,500 msg/s for 5 min, SQL Server only
tests/integration/scripts/run-bench.sh --scenarios b6 --sources mssql \
  --stress-duration 300 --stress-rate 1500 --stress-window 5 --stress-max-backlog 5000

# Warmup 500 events, no E2E consumer, custom quota, SQL Server only
tests/integration/scripts/run-bench.sh --scenarios b2 --sources mssql --warmup 500 \
  --no-e2e --quota arteria=4:2048 --quota kvrocks=2:1024

# Idle baseline only
tests/integration/scripts/run-bench.sh --scenarios b0 --idle-seconds 10

# Always-KV comparison (B4 requires a separate invocation from B1/B2/B3/B6)
tests/integration/scripts/run-bench.sh --quick --scenarios b0,b4
```

Environment variables match `scripts/run-integration.sh`: `CDC_IT_PROJECT` (default
`cdc-bench`), `CDC_ARTERIA_PORT` (default `15680`), `CDC_ARTERIA_ADMIN_PORT` (default
`15681`), `CDC_MSSQL_PORT`, `CDC_MONGO_PORT`, `CDC_KV_PORT`, `CDC_MINIO_PORT`,
`CDC_MINIO_CONSOLE_PORT`, `CDC_MONGO_IMAGE`, `CDC_MINIO_IMAGE`, `CDC_MC_IMAGE`, and
`ARTERIA_BIN`. Additional knobs: `CDC_BENCH_RUNS`, `CDC_BENCH_SQL_ROWS`,
`CDC_BENCH_MONGO_DOCS`, `CDC_BENCH_IDLE_SECONDS`, `CDC_BENCH_INTERVAL_MS`,
`CDC_BENCH_DRAIN_TIMEOUT`, `CDC_BENCH_MIX_RATE`, `CDC_BENCH_MIX_DURATION`,
`CDC_BENCH_WARMUP_EVENTS`, `CDC_BENCH_BACKLOG`, `CDC_BENCH_B5_CONSUMERS`,
`CDC_BENCH_CONSUMER_BATCH`, `CDC_BENCH_CONSUMER_CREDIT`, `CDC_BENCH_CONSUMER_WINDOW_MS`,
`CDC_BENCH_STRESS_DURATION`, `CDC_BENCH_STRESS_RATE`, `CDC_BENCH_STRESS_BATCH`,
`CDC_BENCH_STRESS_MAX_BACKLOG`, `CDC_BENCH_STRESS_WINDOW_SEC`,
`CDC_BENCH_STRESS_DRAIN_TIMEOUT`, `CDC_BENCH_LEASE_TTL_MS` (default 30000; heavy mixed
phases can exceed the 5s integration-test lease TTL),
`CDC_BENCH_E2E`, `CDC_BENCH_QUOTAS`, `CDC_BENCH_QUOTA_SPECS`,
`CDC_BENCH_B3_BATCH_SQL` (default 100), `CDC_BENCH_B3_BATCH_MONGO` (default 50),
`CDC_BENCH_SCENARIOS`, `CDC_BENCH_SOURCES`, `CDC_BENCH_RESULTS`, `CDC_BENCH_KEEP`,
`CDC_INLINE_CHUNK_SIZE`.
`CDC_SQL_METRICS_PORT`/`CDC_MONGO_METRICS_PORT` default to `9101`/`9102`.

B1 derives its event count from `--mix-rate * --mix-duration` and its pacing batch/tick from the
rate; B3 uses the same `--rows`/`--docs` counts as B2/B4. `--quick` defaults to 100 rows/docs,
2 s at 50 msg/s for B1, a 60 s drain timeout, 20 warmup events, 500 B5 backlog events,
10 s B6 stress with a 500-event backlog cap, and a 32-message consumer batch. `dotnet` and the
sibling `../arteria` checkout are required when B5 or the E2E consumer is enabled (B1–B4/B6
with `--no-e2e` do not build the harness).

The runner starts the compose stack with `podman compose -p "$CDC_IT_PROJECT"` and removes
only that project's containers/volumes on exit. Set `CDC_BENCH_KEEP=1` or pass `--keep` to
keep it for inspection.

## Outputs

Artifacts go to `tests/integration/results/` (override with `--results`):

- `results.json` — host info, config snapshot (including warmup, quotas, consumer settings),
  top-level `quotas`, all phase records (including engine, broker and Kvrocks telemetry, B1/B3
  mix/routing metadata, `e2e` consumer metrics and B5 publish/per-consumer breakdowns), and
  per-scenario summary with medians/ranges.
- `phases.csv` — one row per `(run, scenario, service)` with cgroup metrics, engine/prom
  deltas, broker/Kvrocks telemetry, and appended E2E/consumer columns (`e2e_msgs_per_s`,
  `drain_msgs_per_s`, latency p50/p95/p99, acked/unique/failed, blob-missing delta, KV GET/MGET
  counts, consumer CPU/RSS, `b5_backlog`).
- `tables.md` — human-readable markdown tables with medians/ranges, engine metrics,
  telemetry, E2E hydrated latency/throughput, B5 drain tables and per-consumer breakdown,
  B6 sustained-stress window throughput/backlog summary, Environment quota/warmup/E2E lines.
- `stress-b6-<source>-<run>.json` — B6 per-window engine/topic telemetry and stress summary
  (also embedded under the phase `stress` object in `results.json`).
- `samples-*.csv` — raw 200 ms sampler time series (`samples-b0-<run>.csv`,
  `samples-b1-<source>-<run>.csv`, `samples-b2-<source>-<run>.csv`,
  `samples-b3-<source>-<run>.csv`, `samples-b4-<source>-<run>.csv`,
  `samples-b5-<source>-c<N>-<run>.csv`, `samples-b6-<source>-<run>.csv`).

## Sampler standalone

```sh
tests/integration/scripts/sample-cgroup.sh --duration 5 --interval-ms 200 \
  --output /tmp/cdc-samples.csv cdc-bench_mssql_1 cdc-bench_arteria_1
```
