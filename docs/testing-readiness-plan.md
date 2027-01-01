# Testing Readiness Plan (blockers 1–5)

Goal: get `arteria-cdc` from unit/component-green to **end-to-end testable** against real
SQL Server CDC, MongoDB Change Streams, Kvrocks, Arteria and the optional CDC hydrators.

Current baseline (2026-12-30):

- `blood check`, `blood lint`, `blood test` pass (81 tests) and
  `blood build arteria.cdc.main.main` succeeds.
- Generic clients live in `../arteria/client/{blood,dotnet}` (Blood, F#, C# + Wolverine);
  C# generic tests pass.
- CDC hydration adapters live in `hydrate/{blood,dotnet}`: Blood 20 tests (including 10 gated
  live tests), .NET 18 always-on + 9 gated live/fidelity/event-id tests pass against
  fakes/loopback and real broker/Kvrocks.
- End-to-end baseline: live engine loops, real DB/plugin execution, KV/broker integration,
  backup/restore/rewind including failure variants, data-fidelity drills, multi-node broker
  failover, Mongo 286 fail-closed injection, Blood broker-process restart, live Wolverine and
  DLQ/redrive, and Blood/.NET hydration live loops are verified. All readiness phases below are
  implemented; benchmark B0–B5, E2E hydrated metrics, warmup exclusion and cgroup quotas are
  implemented with documented caveats.

Order: **P5 → P1 → P2 → P3 → P4** (wire package edge and client loop first, then engine paths,
then live infrastructure, then resilience/backup).
Progress (2026-12-30, started):

- [x] Phase 0 package pin: `arteria/client/blood` now uses a workspace sibling dependency for
  `arteria.wire`; `arteria-cdc` pins `arteria.client` + `arteria.wire` from `arteria` commit
  `2049250` in `package.lock` (no copied client code; later bumped to `30fce39` for `max_frame`
  publish splitting and sliding-window publish and to `540ae9f` for borrowed batch publish,
  pipelined topic declarations and generation-bound settlements).
- [x] Phase 5 Blood live loop: `hydrate/blood/live.blood` (`CdcConsumer.settle_delivery` /
  `CdcConsumer.run` / `CdcConsumer.run_batch`) settles ACK/NACK/dead-letter over
  `arteria.client.Client`; gated live tests passed against a locally built Arteria broker
  (`ARTERIA_TEST=127.0.0.1:15680`, `ARTERIA_TEST_KV=redis://127.0.0.1:6666`,
  `ARTERIA_TEST_ADMIN=127.0.0.1:15681`). Optional batching (`CdcConsumer.consume_batch`)
  coalesces ref/chunk roots into one `MGET` while filtering pre-hydration and making zero KV
  calls for inline-only batches. Live tests cover unACKed in-flight redelivery after consumer
  connection loss and admin replay from `min_age_ms` retention with a second KV hydration.
- [x] Phase 1 engine code: `engine/runtime.blood` + `cmd_run`/`cmd_snapshot` implement source
  open/validate, lease acquire/renew/release, `core.prepare_batch` KV writes, confirm checks,
  checkpoint CAS, source ack, and resumable snapshot state; 18 engine tests (including a loopback
  publish test with embedded KV + metric export) + binary build pass. `run` exposes optional
  Prometheus `GET /metrics` + `GET /health` (`metrics.listen` / `ARTERIA_CDC_METRICS_LISTEN`) with
  published/inline/offloaded/bytes/commit-latency/blob-put-failure metrics, and SIGTERM/SIGINT
  drain the current batch, release the lease, stop metrics, and exit cleanly.
- [x] Compose stack: build contexts, `arteria` env/listen override, healthchecks, MinIO bucket
  dependencies, SQL Server/MongoDB/Kvrocks/MinIO/Arteria services and cdc env. Runtime image now
  includes unixODBC + FreeTDS ODBC + libmongoc2/libbson2; compose runs `mssql-init` (DB, snapshot
  isolation, CDC, capture job + readiness wait), `mongo-init` (replica set + pre/post-image
  collection) and `minio-init` (backup/KV buckets), plus SQL Server and MongoDB engine services.
  Verified `podman compose up -d --wait` returns 0, and inserts into both compose DBs publish to
  `cdc.siscred.dbo.Orders` and `cdc.mongo-it.orders` with checkpoints advanced.
- [x] Phase 2 live SQL Server/MongoDB plugin tests:
  - MongoDB (`mongo:8.2` replica set + libmongoc 2.6): `snapshot --once` published snapshot rows
    and set the operation-time watermark; `run --once` captured post-snapshot inserts, updates,
    deletes and replaced docs via resume token, persisting new tokens across restarts. Verified
    ObjectId, UUID, binary, string and numeric `_id` keys plus chunked/ref offload. Fixed during
    the run: `atClusterTime` find requires `readConcern: snapshot` (and balanced JSON braces);
    mixed `_id` snapshot pagination uses `$expr` so BSON cross-type ordering does not silently
    skip rows; `mongoc_change_stream_next` uses current `bool` + `const bson_t **` ABI; watch
    options carry `maxAwaitTimeMS`; engine declares topics before publishing.
  - SQL Server (`mssql/server:2022` + FreeTDS ODBC): live `snapshot` and `run --once` validated
    against `dbo.Orders` and a `dbo.Special` table with NVARCHAR PK and DECIMAL/DATETIME2/
    DATETIMEOFFSET/UNIQUEIDENTIFIER/VARBINARY/Unicode columns; verified insert, update `(3,4)`
    pairing with `max_events=1`, delete, snapshot pagination, chunked ref payloads and C# hydration
    of emitted messages. Fixed during the run: shim `w_reserve` overflow buffer bug; capture
    column filter; ODBC Unicode via wide UTF-16 query/result conversion (`SQLExecDirectW`/
    `SQLDriverConnectW` + `SQL_C_WCHAR`) so Unicode keys/literals are not mangled; poll cusor
    excludes rows at the checkpoint `(lsn, seqval)` when operation is 0; trailing `3` fetches its
    matching `4` in the same poll; capture-instance rotation is surfaced fail-closed; retention
    gap returns `RetentionGap`.
  - Live Mongo pre/post-images: watch requests `fullDocumentBeforeChange: whenAvailable`;
    update/delete on a pre/post-image collection preserved `before` documents, and a ~9 MiB
    document update surfaced driver error `10334` mapped to `SourceError.Unsupported`.
  - Mongo drop/rename lifecycle is verified live: a dedicated collection emits `drop`/`rename`
    `op = t` markers, the engine checkpoints the following `invalidate` tokens, and resumes with
    `startAfter` to capture inserts after each invalidate. Mongo `286` (`ChangeStreamHistoryLost`)
    is verified live by `run-mongo-retention.sh` using a server-side `failCommand` injection on
    the change-stream `aggregate`/`getMore` path (`enableTestCommands=1`); it asserts
    `SourceError.RetentionGap`, byte-identical unchanged checkpoint, no publish, and successful
    resume from that same checkpoint after clearing the injection. A physical 990 MiB+ oplog
    overwrite cycle remains impractical for a short test; the injected path still exercises real
    libmongoc/C shim/engine error mapping and fail-closed ordering. The full compose stack starts
    and runs both engines.
- [x] Phase 3 live KV/Arteria/hydration integration and failover:
  - Real Kvrocks verified for engine checkpoints/blobs, `status`, `rewind --earliest`/`--from-ms`
    (checkpoint/snapshot deletion + audit key), blob TTL + untimed checkpoint, comma-separated
    dead-first endpoint failover, and dead-only endpoint failing without checkpoint advance.
  - Real S3/MinIO verified for engine `kv.kind = "s3"`: SigV4 PUT/GET/CAS/delete, lease cleanup
    and rewind. Engine's HTTP client now explicitly allows operator-supplied plain/private
    endpoints so local MinIO works.
  - Blood live hydration loop passed against local Arteria (`ARTERIA_TEST`); C# live hydration
    passed against real Arteria + Kvrocks (chunked ref, blobs remain after ACK); engine-produced
    SQL Server and MongoDB inline/ref/chunked messages hydrated by an external C# consumer.
    Missing/hash-mismatch retry and `cdc_blob_missing_total`/alert behavior are covered by
    Blood/.NET unit tests.
  - Multi-node Arteria failover: two-node local cluster; killing the active entry node while the
    engine was publishing made it retry the same batch and reconnect to the surviving node,
    advancing the checkpoint and storing the post-failover message. Engine now retries transient
    `arteria.client` transport/`CLOSED`/`ShuttingDown` publish errors with lease renewal while
    `--once` attempts are bounded.
  - Live engine metrics + shutdown: verified `/metrics` serves prefixed `arteria_cdc_*` counters
    and histogram and updates after a published event; SIGTERM exits 0, releases the lease, closes
    the metrics listener, and leaves the checkpoint durable.
  - Blood live tests now cover inline delivery, chunked ref hydration through `RespBlob`
    against real Kvrocks (ACK, blobs retained), missing root/chunk and corrupt-root NACK/retry
    until repaired, unreachable-KV retry, `run_batch` hydrating multiple refs per round,
    redelivery after consumer connection loss, and `min_age_ms` retention with admin replay and
    second hydration; topics/subscriptions use `cdc.*` ACLs. C# live tests cover missing-blob
    and corrupt-blob alert/metric/retry and recovery after repairing/seeding, plus chunked ref
    hydration.
  - Added `tests/integration/scripts/run-integration.sh`: brings up the full compose stack,
    checks configs/metrics, publishes SQL Server + MongoDB insert/update/delete events, runs
    one-off snapshot processes for both sources, directly verifies offloaded chunked blob
    headers/SHA-256/TTL over RESP, tests SQL capture-instance rotation and retention-gap
    fail-closed behavior, tests SQL rewind/audit/replay, SIGKILLs and restarts both SQL Server
    and MongoDB engines to verify lease expiry/reacquisition and checkpoint continuity, restarts
    the Arteria broker and confirms both engines resume, runs a one-off S3/MinIO KV snapshot, and
    verifies MongoDB `drop`/`rename` lifecycle markers and resume across both `invalidate`
    tokens (including invalidate events without a namespace), starts the compose `ha` profile
    `kvrocks-replica` to verify replication/read-only state plus dead-first endpoint rotation
    and dead-only fail-closed behavior, performs a MinIO backup → data-volume wipe → restore
    drill, runs the gated Blood and .NET live hydration tests (with admin env for replay),
    checks `min_age_ms` retention plus `arteria ctl replay --earliest` on an idle ACKed live
    subscription, and runs the field-for-field data fidelity test. Extended gates also run live
    Wolverine + DLQ/redrive, Mongo 286 fail-closed injection, Blood broker-process restart,
    multi-node Arteria HA failover (`run-broker-ha.sh` + `broker-ha-compose.yml`), embedded KV
    snapshot/run/status + `blobd` HTTP serving of every root/chunk key with header/zstd/SHA-256
    and 404 checks plus deterministic delivery `ArteriaId` vs envelope `event_id` verification
    (`run-embedded-blobd.sh` + `EventIdIntegrationTests`), and restore rejection variants
    (`run-restore-failures.sh`); `CDC_IT_SKIP_EXTENDED=1` skips them for a shorter smoke run.
  - Blood live test added for broker-process restart mid-delivery: the consumer holds an
    unACKed in-flight delivery, `run-blood-broker-restart.sh` SIGKILLs and restarts the broker
    process, and the consumer reconnects and receives the same message again before ACKing.
  - Live Wolverine/DLQ coverage: live Wolverine `UseArteriaCdc` consumes inline + chunked ref
    through real Arteria/Kvrocks; retry exhaustion and `DeadLetterOnMissingBlob` dead-letter
    paths were verified with admin DLQ inspection, blob repair and redrive. This exposed and
    fixed a real redrive bug: `$redrive.<subscription>` deliveries were not hydrated/typed, and
    now resolve their mapped `CdcChange<T>` type or fail closed.
- [x] Phase 4 MinIO backup/restore/rewind drill: ran `arteria ctl snapshot` against a local
  Arteria broker, mirrored the snapshot to MinIO, deleted the broker data directory, restored
  from MinIO, confirmed topics/messages via `arteria ctl`, rewound the SQL Server source
  checkpoint/snapshot state with `arteria-cdc rewind --from-ms`, wrote the rewind audit, replayed
  with `arteria-cdc run --once`, and confirmed idempotent broker dedup left the topic at 4
  messages. `run-restore-failures.sh` additionally verifies older-snapshot restore with
  older-reference/zero/earliest rewind clamping, audit/replay, and fail-closed behavior for
  missing/corrupt/truncated S3 objects and partial restores while preserving existing broker
  data; `deploy/backup-sidecar/README.md` documents the staged restore/recovery runbook.


- [x] Benchmark tooling: `tests/integration/scripts/sample-cgroup.sh` (cgroup v2 CPU/RSS/IO/thread
  sampler) and `tests/integration/scripts/run-bench.sh` implement B0 idle baseline, B1 steady
  realistic mix, B2 small-inline throughput, B3 hybrid mixed throughput, B4 always-KV throughput,
  and B5 consumer backlog drain (1/2/4 hydrated `Arteria.Cdc.Client` consumers via
  `tests/integration/harness/CdcBenchHarness.csproj`) for SQL Server and MongoDB, with engine/
  broker Prometheus and Kvrocks `INFO` telemetry, cgroup quota enforcement (`--quota`/default
  service caps), warmup exclusion (`--warmup`, default 2000 events), and E2E hydrated msgs/s +
  latency p50/p95/p99 for B1–B5 (B1–B4 use the benchmark-written `updated_at`/`updatedAt`
  timestamp as the write-time proxy since CDC payloads carry no exact transaction commit time;
  B5 uses synthetic wire envelopes and documents its scope). Results write `results.json`,
  `phases.csv`, `tables.md`, and `samples-*.csv` under `tests/integration/results/`; verified
  quick compose runs across SQL Server/MongoDB and all scenarios. B6 adds a sustained/saturation
  stress profile (default 300s, optional paced rate, closed-loop backlog cap, per-window engine
  throughput series and drain summary) for finding sustained CDC→Arteria maximum throughput.
- [x] Message-transport fidelity (DB → source plugin → engine → Kvrocks/Arteria → C# hydration
  client): `tests/integration/scripts/run-fidelity.sh` + `fidelity-fixture.py` generate
  deterministic rich SQL Server and MongoDB data (composite/type-diverse values, Unicode/special
  characters, NULL transitions, binary LOBs, ObjectId/UUID/string/NumberLong keys, update,
  replace and delete, inline/single-ref/chunked payload tiers) plus snapshot rows/docs. The
  gated `FidelityIntegrationTests` consumes live and snapshot topics through real Arteria +
  Kvrocks and compares every delivered record's source/table/key/op/schema and before/after
  values field-for-field (semantic EJSON comparison for Mongo documents). Gap review against
  `testing-plan.md`: this is the needed core of T02–T05/T07 (arrival in the client with exact
  values); B1/B3/B5 benchmarks, multi-node broker/HA failover, backup/restore and exhaustive
  failure injection are not needed for transport-fidelity coverage. Running it exposed and fixed
  four transport-path bugs: SQL Server LOB CDC needs `max text repl size = -1`; SQL wide-ODBC
  chunking used an odd byte budget that shifted UTF-16 code units; libbson relaxed EJSON turned
  Int64 into imprecise doubles (now canonical EJSON with `$numberInt` support); and the Mongo
  watch buffer-resize retry advanced the change stream instead of returning the same event.

---

## Phase 0 — Shared prerequisites (before blockers)

### 0.1 Pin `arteria.client` without copying code

- Resolve how `arteria-cdc` consumes `arteria`'s Blood client:
  - Preferred: publish or pin `arteria.client` + its `arteria.wire` dependency from the
    `arteria` Git repo in `package.lock` (`Dep { source: .Git { ... } }`) and confirm Blood
    resolves both packages.
  - If Blood's `.Git` package export rejects the current relative `.Path "../../wire"`
    dependency in `client/blood/package.blood`, adjust the `arteria` package manifest to a
    self-contained/pinned `arteria.wire` Git source (or another supported package boundary).
  - Do not vendor or copy `client/` or `wire/` into `arteria-cdc` (AGENTS.md rule).
- Pin the exact commit/tag in `package.lock`; run `blood pkg lock --offline` verification.
- Acceptance: `blood check` passes in `arteria-cdc`; `engine` and `hydrate/blood` can import
  `arteria.client` and `arteria.wire` with no local path hacks.

### 0.2 Compose/local stack baseline

- Ensure `deploy/compose/docker-compose.yml` brings up:
  - SQL Server 2022 with CDC-enabled test DB/table.
  - MongoDB 7 replica set (`rs0`) with pre/post images where required.
  - Kvrocks (primary, plus optional replica for read-only hydration/failover tests).
  - Arteria broker with a test token and `sync = "group"`, plus a topic fixture with
    `min_age_ms` for replay tests.
  - MinIO (S3-compatible) for backup archive drill.
- Add image healthchecks/readiness waits used by the test runbook.
- Document `ARTERIA_CDC_*` override matrix for each scenario.

---

## Phase 5 — Blood hydration live delivery loop

### Tasks

1. Add a live consumer adapter in `hydrate/blood` (or a small adjacent module) over the pinned
   `arteria.client.Client`:
   - `next_delivery(timeout)` loop.
   - Pass `delivery.body` to `CdcConsumer.consume`.
   - Settle tag:
     - `Ack`/`SkippedAck` -> `client.ack(tag)`
     - `Retry(reason)` -> `client.nack(tag, dead=false, reason)` (broker retry policy/backoff)
     - `DeadLetter(reason)` -> `client.nack(tag, dead=true, reason)`
   - Handle connection loss/reconnect without dropping in-flight deliveries; replay comes from
     broker.
2. Optional batching window: when multiple deliveries are available together, parse envelopes,
   filter pre-hydration, and call `hydrate_batch` so ref roots/chunks coalesce into one `MGET`.
   Inline deliveries must never issue KV calls.
3. Wire metrics/counter parity: `cdc_blob_missing_total` equivalent or logging hook on missing/
   hash mismatch; never ACK those.
4. Add tests:
   - Unit: loop state transitions using fake `BlobBackend` + fake delivery iterator.
   - Live: loopback Arteria broker fixture (like client tests) or real broker gated by
     env; real Kvrocks for GET/MGET; assert inline = 0 KV calls, ref/chunked = 1 MGET,
     missing/hash mismatch -> retry NACK and never ACK.
5. Update `hydrate/blood/README.md` with activation/API example.

### Acceptance

- `blood test hydrate/blood` passes with new loop tests.
- A Blood consumer connected to a real Arteria + Kvrocks harness ACKs inline/ref/chunked CDC
  messages and survives a broker restart/reconnect with at-least-once delivery.

---

## Phase 1 — Engine `run` and `snapshot` live loops

This is the main blocker: `engine/main.blood` currently prints placeholders for `run` and
`snapshot`.

### Tasks

1. **Arteria bridge in `engine`**
   - Add engine adapter around `arteria.client.Client` implementing/publishing via core
     `Publisher` semantics: `publish_batch(messages)` waits for all confirms, maps zero/non-zero
     outcome codes to `PipelineError.Publish` / `ConfirmRejected`.
   - Map core topics/messages/16-byte IDs to `arteria.wire.Message`/`Id`/headers.
   - Use configured `ARTERIA_CDC_ARTERIA_NODES`, token, client name, reconnect settings.
2. **Engine `run`**
   - Load config; open source (`SqlServerSource` / `MongoSource`) with capability services
     (`OdbcSys`/`MongoSys`), open KV (`KvBackend` Resp/Embedded/S3) and client.
   - `validate` source; check checkpoint vs retention (fail closed on `RetentionGap`); acquire/
     renew lease key `cdc:v1:lease:<source>` with random owner; fail closed if lease lost.
   - Loop: `poll_batch(from, max_events, max_bytes, poll_wait_ms)` -> core
     `process_batch` pipeline (encode -> inline/ref KV write -> publish batch -> confirms ->
     checkpoint CAS -> snapshot state) -> `acknowledge(next_position)`.
   - Never advance checkpoint on KV/publish failure; retry same batch idempotently.
   - Support `--once`, graceful signal shutdown, logging/metrics output.
3. **Engine `snapshot`**
   - Open source + KV + client; resolve table/collection from `--table` or config; load/restore
     `SnapshotState` from `cdc:v1:snapshot:<source>:<table>`; iterate `source.snapshot(table,
     cursor, max_rows)` pages and publish pages through the same pipeline/KV path; persist
     cursor/watermark state until `done`; capture high watermark for later streaming start.
   - Re-running resumes cleanly after crash (v1 restart semantics as documented).
4. **Tests**
   - Engine unit tests with fake source/KV/publisher (or loopback broker + fake source) covering
     happy path, KV failure, publish refusal, checkpoint CAS failure, lease loss, resume after
     crash, and `--once`.
   - Live runbook against compose using `SqlServerSource`/`MongoSource`.
5. Update `deploy/arteria-cdc.toml`, CLI help, and README workflow.

### Acceptance

- `arteria-cdc run --once` against a test DB produces confirmed Arteria messages, correct
  checkpoint in Kvrocks, and no checkpoint advance on injected KV/publish failure.
- `arteria-cdc snapshot --table ...` emits `op = r` records and leaves resumable snapshot state.

---

## Phase 2 — Real DB plugin integration testing

### SQL Server (`plugins/sqlserver`)

1. In compose/test DB: enable CDC on a database and a table with a primary key containing
   special characters and varied types (`DECIMAL`, `DATETIME2`, `DATETIMEOFFSET`, `UNIQUEIDENTIFIER`,
   `VARBINARY`, `NVARCHAR` with accents/symbols).
2. Run `validate`, `snapshot`, `poll_batch` through `arteria-cdc`:
   - Insert/update/delete rows; verify `_CT` ordering `(start_lsn, seqval, operation)` and
     `(3,4)` pairing never split across batch boundaries (`max_events=1` boundary test).
   - Verify canonical keys and lossless `Value` kinds match JSON snapshots.
3. Failure cases:
   - Cleanup/_CT retention gap -> `RetentionGap` fail closed.
   - Create second capture instance (schema rotation) -> rotation surfaced/selected.
   - Restart broker/engine mid-batch -> replay from checkpoint, no duplicates/loss after
     dedup/idempotency.
4. Verify ODBC shim loads real `msodbcsql18`/FreeTDS in container.

### MongoDB (`plugins/mongodb`)

1. Replica-set fixture with test collection and pre/post images enabled where possible.
2. Exercise insert/update/replace/delete, `ObjectId`/UUID/binary/string keys, document/array
   values, snapshot with `readConcern: majority` + `atClusterTime`.
3. Resume token checkpoint and restart; invalidate/rename/drop lifecycle behavior.
4. Error mapping tests:
   - `ChangeStreamHistoryLost` (286) -> `RetentionGap`.
   - `BSONObjectTooLarge` (10334) / >16 MiB -> `Unsupported`.
5. Verify real `libmongoc` shim linking and `mongodb+srv`/auth config where feasible.

### Acceptance

- Both plugins pass live CRUD + snapshot + restart tests against compose; no schema/key/type
  mismatch against direct database reads; errors map to documented `SourceError` variants.

---

## Phase 3 — Live KV / Arteria integration

### Tasks

1. Live Kvrocks tests for engine:
   - `check`, `status`, `rewind --earliest` / `--from-ms` against real Kvrocks (RespKv), not only
     embedded.
   - Verify checkpoint/lease/snapshot/rewind audit keys and TTL behaviour; restart/reopen state.
   - Primary+replica endpoint list: stop primary, confirm engine fails closed/rotates on retry
     without advancing checkpoints; consumers prefer replica.
2. Live Arteria + generic clients:
   - C# and F# generic clients publish/consume plain messages against real broker (live tests
     with `ARTERIA_TEST`).
   - Blood generic client live tests (declare/publish/consume/failover) with `ARTERIA_TEST`.
3. Live CDC hydration through real broker + Kvrocks:
   - Reuse compose: engine/test producer writes inline + ref + chunked events from CDC fixtures
     (or test publisher using core envelope encoding), consumers (Blood, C# `Arteria.Cdc.Client`,
     C#/F# Wolverine) hydrate.
   - Assert: inline 0 KV calls; ref/chunked 1 GET/MGET; batch publishes/consumes coalesce MGET;
     missing blob/hash mismatch increments `cdc_blob_missing_total`, alerts, never ACKs; blobs
     remain after ACK; transient Kvrocks stop -> retry succeeds without DLQ.
4. Rewind/replay scenarios:
   - Consumer ACKs, stop consumer; `arteria ctl replay` / new subscription starts from earliest
     retained segment (verify `min_age_ms`); re-hydrate all events within TTL.
   - Engine `rewind` deletes producer checkpoint/snapshot and writes rewind audit; restart run
     replays from source retained window.
5. Multi-node broker failover: two Arteria nodes; kill/refuse active node, client rotates on
   `CLOSE(Busy)`/disconnect and resumes.

### Acceptance

- Live integration matrix for Blood/F#/C# consumers + hydration passes with real broker/Kvrocks.
- Failure injections produce the documented ACK/NACK/retry/dead-letter behavior and metrics.

---

## Phase 4 — Backup + rewind drill

### Tasks

1. Add MinIO bucket lifecycle/retention config for S3 archive; test `aws s3 sync` from
   `deploy/backup-sidecar/README.md`.
2. Automate/runbook the sidecar:
   - `arteria ctl snapshot` creates `backup_dir/arteria-<ms>`.
   - Sync snapshot to `s3://<bucket>/arteria-snapshots/`.
   - Enforce local `min_age_ms` vs archive retention policy.
3. AZ/EBS-loss restore drill:
   - Produce/consume events; capture latest snapshot timestamp; stop broker/engine.
   - Wipe/swap Arteria data volume; restore newest snapshot from MinIO; start Arteria; wait
     `/ready`.
   - Run `arteria-cdc rewind --config ... --source ... --from-ms <snapshot_ms - safety_margin>`
     (or `--earliest`) and verify audit key `cdc:v1:rewind:<source>`.
   - Restart engine `run`; replay gap from source retention; consumers hydrate and ACK.
   - Assert: no lost rows, consumer watermarks catch up, `cdc_blob_missing_total == 0`, replay
     within source retention and 30-day blob TTL.
4. Failure/recovery variants:
   - Restore older snapshot than newest, rewind safely clamps to zero / earliest retained.
   - Missing/corrupt S3 object/partial restore -> restore fails closed; operator runbook.
   - Verify `engine/backup.blood` planner commands match the runbook/docs (source of truth).

### Acceptance

- Full drill completes against compose MinIO + SQL Server/Mongo test sources, with documented
  RPO/RTO observations and no data loss after replay.

---

## Overall exit criteria for "ready for end-to-end testing"

1. `arteria.client` pinned cleanly from `arteria` in Blood workspaces; no copied client code.
2. Engine `run` and `snapshot` are real implementations with unit + live tests.
3. SQL Server and MongoDB live CDC tests pass (snapshot + CRUD + restart + error mappings).
4. Blood, F#, C#, and hydration consumers pass live broker/Kvrocks integration, including
   restart/failover/transient KV/missing blob behavior.
5. Backup → restore → rewind → replay drill passes end-to-end with audited checkpoints and zero
   blob-missing events.

### Test commands / gates

```sh
# deterministic gates (both repos)
cd ~/Projects/arteria-cdc && blood check && blood lint && blood test
cd ~/Projects/arteria-cdc && blood build arteria.cdc.main.main
dotnet test hydrate/dotnet/Arteria.Cdc.slnx
cd ~/Projects/arteria/client/dotnet && dotnet test Arteria.slnx

# live (env-gated, after compose stack is up)
ARTERIA_TEST=127.0.0.1:5680 blood test client/blood
ARTERIA_TEST=127.0.0.1:5680 dotnet test ../arteria/client/dotnet/Arteria.slnx
# live CDC plugin/engine suites added in Phases 1-4 (env vars documented in README)
```

### Suggested execution order / milestones

| Milestone | Work | Exit |
| --- | --- | --- |
| M0 | Package pin + compose healthchecks | `blood check` with `arteria.client` dep; stack starts |
| M1 | Phase 5 Blood live hydration loop | Blood consumer live test green |
| M2 | Phase 1 engine `run` + `snapshot` | SQL Server/Mongo `--once` live runs |
| M3 | Phase 2 real DB plugin suites | CRUD/snapshot/restart/error tests green |
| M4 | Phase 3 live KV/Arteria/hydration matrix | consumers + failover + replay green |
| M5 | Phase 4 backup/rewind drill | restore + replay drill green; exit criteria met |
