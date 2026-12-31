# arteria-cdc

CDC engine for [Arteria](../arteria): SQL Server (`Siscred.DB`) and MongoDB first, with a hybrid
inline (<= 64 KiB compressed) / KV offload (Apache Kvrocks via `pkg/redis`) payload path. The
full roadmap lives in [`plan.md`](plan.md).

## Status: Stages 2-5 (engine, KV/backup, optional CDC hydration adapters)

- **Core (Stage 2, pure Blood, `caps: []`):** `arteria.cdc.core` — canonical models, envelope v1,
  canonical PK escaping, deterministic 16-byte event ids, SHA-256 + zstd codec with fixed 45-byte
  blob header/chunk manifest, `CdcSource`/`KvStore`/`Publisher` traits, crash-safe pipeline,
  snapshot state (v1/v2), and crash-point matrix tests.
- **DB plugins (Stage 3, pure logic + runtime-loaded FFI):**
  - `plugins/sqlserver` — LSN cursors, `(3,4)` update pairing across batch boundaries, retention
    gaps, capture-instance rotation, snapshot keyset SQL, ODBC `CDC1` decode, `SqlServerSource`
  - `plugins/mongodb` — relaxed EJSON, ObjectId/UUID/binary keys, change-stream ops/lifecycle,
    resume tokens, watch options, majority+atClusterTime snapshots, history-loss/oversized BSON
    errors, `MongoSource`
- **KV adapters (Stage 4):**
  - `kv/resp.blood` — multi-endpoint `RespKv` over `pkg/redis` (Kvrocks/Garnet/Valkey) with
    binary-safe put-if-absent, pipelined batch puts, get/MGET, delete, Lua CAS/lease
    renewal/atomic release and endpoint failover on errors (next operation rotates)
  - `kv/embedded.blood` — `EmbeddedKv` over `pkg/kv` with TTL sidecar metadata, CAS/lease
    renewal/atomic release
  - `kv/http_s3.blood` — `S3Kv` with pure AWS SigV4 signing, conditional PUT/DELETE (`If-None-Match`/
    `If-Match`) and `x-amz-meta-cdc-expires` expiry metadata (MinIO/Garage/Tigris/S3); lease
    release is check-then-conditional-DELETE, so strict atomicity relies on the store honoring
    `If-Match` on DELETE (use RESP or Embedded otherwise)
  - `kv/blobd.blood` — optional HTTP blob server (`BlobApp`) over `EmbeddedKv`
- **Engine Stage 4:** TOML+env config via `pkg/config`/`pkg/toml`, Prometheus registry via
  `pkg/metrics`, `check`, `status`, `rewind`, `blobd`, `cost` commands. `rewind` resets producer
  checkpoint/snapshot state and writes `cdc:v1:rewind:<source>` audit metadata; `backup.blood`
  plans the `arteria ctl snapshot` → S3 sync sidecar and rewind drill; `cost.blood` compares the
  hybrid stack against AWS MSK (see `docs/cost.md`). `run` and `snapshot` now drive the real
  SQL Server/MongoDB sources through the pinned `arteria.client` package (from `arteria`
  commit `2049250`), core `prepare_batch`, KV writes, confirm checks, lease acquisition/renewal,
  checkpoint CAS, and resumable snapshot state. Live runs were verified against local SQL Server
  2022 + FreeTDS/ODBC (`dbo.Orders`, diverse typed/Unicode `dbo.Special`, snapshot/run/rewind,
  rotation/retention errors), MongoDB 8.2 replica set (mixed `_id` types, insert/update/delete,
  resume tokens, chunked refs), Kvrocks, MinIO/S3 KV, and an Arteria broker; the MinIO
  snapshot→restore→rewind→replay drill is recorded in `docs/testing-readiness-plan.md`.
- **Consumer hydration adapters (Stage 5, optional):** generic brokers/protocol clients live in
  [`../arteria/client/dotnet`](../arteria/client/dotnet) and [`../arteria/client/blood`](../arteria/client/blood);
  `arteria-cdc` only adds CDC-specific hydration adapters that plug into those clients:
  - `hydrate/blood` (`arteria.cdc.hydrate`) — Blood envelope parser, pre-hydration filter,
    inline/ref/chunked/batch hydration through a read-only `BlobBackend` (`RespBlob` over
    `pkg/redis`), header/max-size/SHA-256 verification, zstd decode, and `CdcConsumer` ACK/NACK/
    dead-letter state machine.
  - `hydrate/dotnet/Arteria.Cdc.Client` — C# CDC models, `CdcHydrator`, `RedisCdcBlobStore` with
    multi-endpoint rotation, batch `MGET`, typed `CdcChange<T>`, `CdcConsumer` over the generic
    C# `Arteria.Client.CSharp`, metrics and missing-blob alerts.
  - `hydrate/dotnet/Arteria.Cdc.Wolverine` — optional CDC integration for the generic
    `Arteria.Wolverine.CSharp` transport (`UseArteriaCdc`), hydrating mapped
    `cdc.<source>.<table>` topics before handler dispatch while plain messages keep using
    `UseArteria`.
  - `hydrate/dotnet/Arteria.Cdc.Tests` — 17 always-on NUnit tests including an in-process loopback
    broker and Wolverine host that hydrates and dispatches `CdcChange<OrderRow>`, plus gated live
    tests against real Arteria + Kvrocks (chunked ref hydration, missing-blob retry/metric/alert,
    corrupt-blob retry/recovery) and a field-for-field SQL Server/MongoDB data fidelity test.
- **Clients vs hydration:** no generic Arteria client lives in `arteria-cdc`. Apps reference the
  generic client/transport from `arteria` plus an optional hydration adapter from `arteria-cdc`
  to activate CDC payload decoding. The protocol/wire/clients are shared by CDC and non-CDC
  messages.
- **Layout:** `core/`, `kv/`, `plugins/`, `engine/`, `hydrate/` (Blood + .NET CDC hydration
  adapters), `deploy/` (compose, backup sidecar docs). See `docs/cost.md`,
  `deploy/backup-sidecar/README.md`, and `hydrate/dotnet/README.md`.
- **Test readiness plan:** `docs/testing-readiness-plan.md` records the completed readiness
  coverage (package pin, engine live loops, live DB/KV/hydration tests, backup/rewind drill,
  broker failover, Mongo retention gap, Wolverine/DLQ and data fidelity).
  `tests/integration/scripts/run-integration.sh` runs the compose-backed end-to-end suite
  (both engines, Mongo lifecycle, metrics, HA Kvrocks replica/failover, crash/broker restart,
  rewind/replay, live Blood/.NET/Wolverine hydration and DLQ/redrive, Mongo 286 injection,
  multi-node broker HA, embedded KV/blobd, deterministic ArteriaId checks, restore failure
  variants, and data fidelity; set `CDC_IT_SKIP_EXTENDED=1` for the shorter smoke run);
  `tests/integration/scripts/run-fidelity.sh` runs the data-fidelity test alone.

## Workflow

Requires Blood 0.0.28 (`toolchain: "0.0.28"` in `workspace.blood`) and Clang 16+ for the C shims.

```sh
blood check
blood test
blood lint
blood build arteria.cdc.main.main -o ./arteria-cdc
blood run arteria.cdc.main.main -- check --config deploy/arteria-cdc.toml
blood run arteria.cdc.main.main -- status --config deploy/arteria-cdc.toml
blood run arteria.cdc.main.main -- rewind --config deploy/arteria-cdc.toml --earliest
blood run arteria.cdc.main.main -- cost
dotnet test hydrate/dotnet/Arteria.Cdc.slnx
tests/integration/scripts/run-integration.sh
tests/integration/scripts/run-bench.sh --quick
```

Runtime native dependencies for live plugins: unixODBC + Microsoft `msodbcsql18` (or FreeTDS)
for SQL Server and `libmongoc-1.0` + `libbson-1.0` (or libmongoc2/libbson2) for MongoDB. The backup
sidecar additionally needs the Arteria binary and AWS CLI. A local Podman Compose stack lives in
`deploy/compose/` with SQL Server/MongoDB/Kvrocks/MinIO/Arteria init services and both engine
services (`podman compose -f deploy/compose/docker-compose.yml up -d --wait`). Environment overrides: `ARTERIA_CDC_SOURCE_ID`,
`ARTERIA_CDC_SOURCE_KIND`, `ARTERIA_CDC_SOURCE_URL`, `ARTERIA_CDC_SOURCE_TABLE`,
`ARTERIA_CDC_SOURCE_CAPTURE_INSTANCE`, `ARTERIA_CDC_SOURCE_MONGO_DATABASE`,
`ARTERIA_CDC_SOURCE_MONGO_COLLECTION`, `ARTERIA_CDC_ARTERIA_NODES`,
`ARTERIA_CDC_ARTERIA_TOKEN`, `ARTERIA_CDC_KV_ENDPOINT`, `ARTERIA_CDC_KV_KIND`,
`ARTERIA_CDC_KV_S3_ENDPOINT`, `ARTERIA_CDC_KV_S3_BUCKET`, `ARTERIA_CDC_KV_S3_ACCESS_KEY`,
`ARTERIA_CDC_KV_S3_SECRET_KEY`, `ARTERIA_CDC_STATE_DIR`, `ARTERIA_CDC_METRICS_LISTEN`, `ARTERIA_CDC_LEASE_TTL_MS`,
`ARTERIA_CDC_INLINE_MAX_BYTES`, `ARTERIA_CDC_CHUNK_SIZE`.
