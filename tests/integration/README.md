# Integration tests

`scripts/run-integration.sh` drives the local Podman Compose stack in
`deploy/compose/docker-compose.yml`:

- starts SQL Server, MongoDB, Kvrocks, MinIO, Arteria and both CDC engines;
- checks `arteria-cdc check`, `/health` and `/metrics` on both engines;
- inserts SQL Server and MongoDB rows and verifies both topics publish and metrics advance;
- runs one-off `snapshot` processes for both sources and checks their snapshot topics;
- runs an offloaded chunked snapshot and directly verifies the 45-byte RESP blob header,
  chunk count, zstd decompression, SHA-256, envelope metadata, and blob TTL;
- verifies SQL Server and MongoDB update/delete events;
- verifies SQL Server capture-instance rotation and retention-gap failures fail closed;
- creates a dedicated MongoDB collection/database, emits `drop` and `rename` lifecycle records,
  and verifies the engine checkpoints and resumes across both `invalidate` events;
- stops the SQL Server engine, runs `arteria-cdc rewind --earliest`, checks the audit key and
  restarted replay checkpoint/metrics;
- SIGKILLs both the SQL Server and MongoDB engines mid-run, inserts rows while down, restarts
  them, and verifies lease expiry/reacquisition plus checkpoint continuity with no duplicate/lost
  events;
- restarts the Arteria broker and verifies both engines reconnect and resume publishing;
- runs a one-off engine `snapshot` against MinIO using `kv.kind = "s3"`;
- starts the optional `ha` profile `kvrocks-replica`, verifies replication and read-only state,
  exercises dead-first endpoint rotation (snapshot succeeds) and dead-only fail-closed behavior
  (snapshot fails without advancing a checkpoint);
- runs a MinIO backup → broker data-volume wipe → restore drill and verifies topics survive;
- runs the gated live Blood and .NET hydration tests against the compose Arteria + Kvrocks,
  including missing/corrupt root/chunk, unreachable-KV retry, in-flight redelivery after
  consumer connection loss, and admin replay/re-hydration (C# covers missing and corrupt blobs
  with metric/alert assertions);
- verifies the broker's `min_age_ms` replay floor and `arteria ctl replay --earliest` on an
  idle ACKed live subscription, asserting retained messages reappear as subscription lag;
- generates deterministic rich SQL Server/MongoDB fixture data (`fidelity-fixture.py`) across
  keys, types, NULL transitions, CRUD operations, and inline/ref/chunked tiers, captures
  snapshots, and compares every delivered record field-for-field in the C# hydrated client
  (`FidelityIntegrationTests`).

With extended tests enabled (default; `CDC_IT_SKIP_EXTENDED=1` skips them), it also runs:

- live Wolverine `UseArteriaCdc` delivery plus retry-exhaustion / `DeadLetterOnMissingBlob`
  DLQ inspection, blob repair and admin redrive (`run-wolverine-dlq.sh`);
- MongoDB `286 ChangeStreamHistoryLost → RetentionGap` fail-closed injection with unchanged
  checkpoint and resume after clearing (`run-mongo-retention.sh`);
- Blood consumer broker-process SIGKILL/restart mid-delivery with redelivery and ACK
  (`run-blood-broker-restart.sh`);
- two-node Arteria broker HA failover with engine reconnect, checkpoint advance and deduped
  replay verification (`run-broker-ha.sh` + `broker-ha-compose.yml`);
- embedded-KV snapshot/run/status with `blobd` HTTP serving every produced root/chunk key and
  deterministic broker `ArteriaId` vs envelope `event_id` verification
  (`run-embedded-blobd.sh` + `EventIdIntegrationTests`);
- older-snapshot restore/rewind clamp/audit/replay and fail-closed handling of missing/corrupt/
  truncated S3 objects and partial restores (`run-restore-failures.sh`).

## Data-fidelity test

`scripts/run-fidelity.sh` can also run on its own against a fresh compose stack (or
`CDC_FIDELITY_USE_EXISTING=1` against an already-running `CDC_IT_PROJECT`). It writes
`expected.json` from `scripts/fidelity-fixture.py`, seeds SQL Server and MongoDB, runs one-off
snapshot engines, waits for the live and snapshot topics, then runs the gated .NET fidelity test.
The test checks source/table/key/op/schema plus exact before/after values (semantic EJSON
comparison for Mongo documents) after hydration through real Arteria and Kvrocks.

## Standalone resilience scripts

Each extended suite is self-contained and can be run alone against unique ports/projects:
`run-wolverine-dlq.sh`, `run-mongo-retention.sh`, `run-blood-broker-restart.sh`,
`run-broker-ha.sh`, `run-embedded-blobd.sh`, `run-restore-failures.sh`, and
`run-reliability.sh` (Phase 2 single-node chaos/idle matrix plus Phase 3 300-table SQL Server and
300-collection MongoDB database-watch scale test, using the locally built engine/broker binaries).
`bench-300-tables.sh` measures the 300-table multi-table SQL Server engine format: by default it
runs 5 minutes (300s) of closed-loop full load with bounded backlog, then drains and prints
steady/overall/1s-peak/5s-peak confirmed messages/sec plus topic/checkpoint verification.
`CDC_BENCH_MODE=preload` runs the fixed preloaded-drain variant instead.
Reuse flags
(`CDC_IT_USE_EXISTING`, `CDC_FIDELITY_USE_EXISTING`, `CDC_EMBEDDED_USE_EXISTING`,
`CDC_RESTORE_USE_EXISTING`) let the first, second, embedded and last reuse a running
`CDC_IT_PROJECT` stack.

Requirements: `podman compose`, an `arteria` binary (`ARTERIA_BIN`), and optionally `blood` /
`dotnet` for the live hydration tests. Host ports can be overridden with `CDC_ARTERIA_PORT`,
`CDC_ARTERIA_ADMIN_PORT`, `CDC_SQL_METRICS_PORT`, `CDC_MONGO_METRICS_PORT`. Image overrides are
supported with `CDC_MONGO_IMAGE`, `CDC_MINIO_IMAGE`, `CDC_MC_IMAGE`; storage/DB host ports can likewise be
overridden with `CDC_MSSQL_PORT`, `CDC_MONGO_PORT`, `CDC_KV_PORT`, `CDC_KV_REPLICA_PORT`,
`CDC_MINIO_PORT`, `CDC_MINIO_CONSOLE_PORT`. Set `CDC_IT_KEEP=1` to keep the stack and volumes for inspection.

```sh
tests/integration/scripts/run-integration.sh
```

## Benchmarks

`scripts/sample-cgroup.sh` samples Podman container cgroup v2 CPU/memory/IO/thread stats, and
`scripts/run-bench.sh` runs B0 idle baseline, B1 steady mixed-rate, B2 small-inline, B3 hybrid
mixed, B4 always-KV, B5 consumer backlog drain (1/2/4 hydrated `Arteria.Cdc.Client`
consumers via `harness/CdcBenchHarness.csproj`), and B6 sustained/saturation stress (default
5 min, optional paced rate, bounded backlog, per-window telemetry) for SQL Server/MongoDB over the compose stack,
including engine/broker Prometheus and Kvrocks `INFO` telemetry, E2E hydrated latency/throughput,
warmup exclusion and cgroup quota enforcement. It writes `results.json`, `phases.csv`,
`tables.md`, and per-run `samples-*.csv` under `tests/integration/results/`. See
`benchmarks/README.md` for usage, options, and caveats.
