# Plan: arteria-cdc (Blood) — CDC engine with Arteria and KV offload

Status: updated for Blood implementation (5-stage roadmap; KV decision locked: hybrid `<=64 KiB` inline + Apache Kvrocks via `pkg/redis`)  
Date: 2026-12-29  
Scope: replace Debezium + Kafka Connect + AWS MSK (Kafka) in a **separate Blood repository** (`/home/aldo/Projects/arteria-cdc`, depending on `arteria.client`), starting with **SQL Server (`Siscred.DB`)** and **MongoDB** in v1 (with **PostgreSQL** and **MariaDB** as good-to-have follow-up plugins), keeping a configurable local replay window (**24–48h default**, optionally archived to S3 for 7–30 days) at much lower infrastructure cost.

---

## 0. End-to-end architecture

```text
source DB (SQL Server CDC / MongoDB Change Streams / future: Postgres, MariaDB)
  -> arteria-cdc (Blood binary, one process per source DB)
       -> DB plugin reads bounded change batch
       -> normalize to ChangeRecord (canonical key, deterministic 16B id, schema)
       -> hash canonical uncompressed JSON (SHA-256) -> compress with std.compress (zstd)
       -> payload routing:
            - if compressed <= inline_max_bytes: embed inline in Arteria message
            - if compressed >  inline_max_bytes (or kv_mode = "always"):
                KV.put_if_absent(cdc:v1:blob:<source>:<event_id>, payload, ttl)
                emit small ref envelope to Arteria
       -> Arteria Client.publish_batch (sync = "group" -> wait for all CONFIRMs)
       -> KV.write_checkpoint(source_id, last_position)
       -> source.acknowledge(last_position)   [Postgres flush_lsn; SQL Server/MariaDB rely on retention]
  -> consumer driver (Blood / .NET)
       -> receives event from Arteria
       -> if ref: fetches blob from KV; decompresses + verifies SHA-256
       -> runs handler, ACKs
```

### Core durability invariants

1. Offloaded blob is durable in KV before any Arteria event references it.
2. All `CONFIRM`s (`sync = "group"`) return `Ok` before the source checkpoint advances.
3. Checkpoint is durable before source feedback advances (PostgreSQL `confirmed_flush_lsn`).
4. Per-event blob keys (`cdc:v1:blob:<source>:<event_id>`) — never content-addressed `sha256` keys with TTL (which can expire shared blobs early on `put_if_absent` hits).

---

## Stage 1 — Prepare Arteria (`/home/aldo/Projects/arteria`)

Arteria today deletes sealed segments as soon as every bound subscription ACKs past them (`broker/core/settle.blood` `release_before`), and `max_age_ms` only force-expires *unacked* segments. To support a configurable replay window (e.g. **24–48h local**, or up to 7 days if desired) safely, prepare Arteria with:

1. **Time-floor retention (`min_age_ms`) on topics**
   - Add optional `min_age_ms: u64` (default `0`, preserving existing queue behavior) to `TopicSpec`, `broker/config.blood`, `deploy/arteria.toml`, `deploy/container.toml`, and `broker/store/log.blood`.
   - In `retain()` (`broker/core/settle.blood`), never `release_before` a sealed segment whose `newest_ms + min_age_ms > now_ms`.
   - Setting `min_age_ms = 86400000` (24h) or `172800000` (48h) keeps local EBS small and restores fast while still allowing short-term replay even after consumers ACK (longer archives live cheaply in S3; see **Reliability without broker replication**).
   - Add `SimDisk` crash/retention tests proving sealed segments survive ACK until `min_age_ms` passes, then are reclaimed.

2. **Subscription replay / seek within retained window**
   - Today a brand-new subscription starts at `topic.start` (oldest retained segment), which works for new consumers once `min_age_ms` is set, but an *existing* subscription cannot rewind.
   - Add an admin endpoint (`POST /api/subscriptions/<name>/replay` + `arteria ctl replay <sub_name> --from-ms <ts> | --earliest`) that resets a paused/idle subscription's `floor`/`cursor` to the first offset at or after `ts` (clamped to `topic.start`), journals/checkpoints the reset, and logs an audit event.

3. **Critical reliability fixes from `docs/audit-fix-plan.md` Phase 0**
   - Fix `deliver()` and `bury()` in `broker/core/settle.blood` so disk read errors (`.Err(Io | Corrupt)`) never silently auto-ACK or drop dead letters.
   - Fix full-duplex poll interest (`Interest.both()`) in `broker/server.blood` so partial writes never stall ACKs or peer links.
   - Bound untrusted `Vec.with_capacity(n)` in `wire/frame.blood` and `broker/store/record.blood`.

4. **Broker load-shedding (`CLOSE(Busy)`) & client library updates (`arteria` repo)**
   - **Broker load-shedding signal (`CLOSE(Busy)`):** add `Code.Busy` to the wire protocol (updating `docs/protocol.md`, `wire/`, `client/dotnet/Arteria.Client/Wire.fs`, `client/dotnet/Arteria.Client.CSharp/Wire.cs`, and `testdata/frames/` together) so an overloaded entry node (e.g., high connection/outbox pressure or disk watermark) can cleanly shed clients onto the next node in `nodes` via the same reconnect path as `CLOSE(ShuttingDown)`.
   - **Blood client (`client/blood/`, `arteria.client`):** already supports explicit batch publishing (`publish_batch`); fix `Client.new` (`client.blood:56`) to pick a **random starting node** (matching `docs/cluster.md` and F# `Arteria.Client` so Blood clients don't all pile onto `nodes[0]`), rotate cleanly on `CLOSE(Busy)`, add `min_age_ms` support on `DeclareTopic`, reuse `tx` buffer + cursor `rx` (`docs/audit-fix-plan.md` Phase 1), and add offline unit tests (`client_tests.blood`).
   - **F# client (`client/dotnet/Arteria.Client`):** add explicit ordered `PublishBatchAsync`, `min_age_ms` on `DeclareTopicAsync`, `CLOSE(Busy)` rotation, and C#-friendly overloads where needed.
   - **F# Wolverine transport (`client/dotnet/Arteria.Wolverine`):** expose an optional incoming delivery transform/hydration hook so F# Wolverine apps can hydrate CDC `ref` payloads transparently before handler dispatch.

5. **TLS boundary for AWS**
   - Arteria has no native production TLS (Blood's `pkg/tls` is pre-alpha/unaudited; `pkg/tls.openssl` wraps Linux OpenSSL 3). Run Arteria behind an Envoy/stunnel TLS terminator (or evaluate `pkg/tls.openssl` in a dedicated spike) to match the existing AWS MSK TCP/SSL security boundary.

---

## Stage 2 — Structure `arteria-cdc` with Blood (`/home/aldo/Projects/arteria-cdc`)

Multi-package Blood workspace following Arteria's own architecture: pure socket-free core tested deterministically, isolated I/O adapters, linear handles for every connection/store.

```text
arteria-cdc/
  workspace.blood                 Blood workspace (pinned toolchain matching Arteria)
  package.lock
  core/                           arteria.cdc.core (no DB/socket caps; pure logic + traits)
    package.blood
    model.blood                   ChangeRecord, Op, Position (SqlServer | MongoDb | Postgres | MariaDb),
                                  ColumnSchema, Value (lossless Decimal/Timestamp/Uuid/Bytes/Document/ToastUnchanged)
    envelope.blood                Envelope v1 (inline | ref), printable canonical PK key,
                                  deterministic 16-byte Arteria Id + event_id
    codec.blood                   canonical JSON, SHA-256 (uncompressed), zstd via std.compress,
                                  optional chunk manifest
    source.blood                  trait CdcSource (validate, snapshot, poll_batch, ack, close)
    kv.blood                      trait KvStore (put_if_absent, get, delete, cas, renew_lease)
    pipeline.blood                bounded batch -> optional KV put -> Arteria publish_batch ->
                                  checkpoint -> source ack; crash-point testable with fakes
    snapshot.blood                per-table consistent snapshot (v1) + DBLog watermark snapshot (v2)
    core_tests.blood              codec, key escaping, deterministic id, crash-point matrix tests
  kv/                             arteria.cdc.kv (KV backend adapters implementing KvStore)
    package.blood
    embedded.blood                Blood `pkg/kv` (local LSM + WiscKey blobs, for checkpoints/embedded blobd)
    resp.blood                    Blood `pkg/redis` (Apache Kvrocks / Microsoft Garnet / Valkey)
    http_s3.blood                 Blood `pkg/http` + `pkg/tls.openssl` (S3 / MinIO / Garage / Tigris)
    blobd.blood                   optional tiny HTTP blob server over Blood `pkg/kv` (`arteria-cdc blobd`)
  plugins/
    sqlserver/                    arteria.cdc.sqlserver (v1 plugin 1: SQL Server native CDC `_CT` tables)
    mongodb/                      arteria.cdc.mongodb   (v1 plugin 2: MongoDB Change Streams via `libmongoc`)
    postgres/                     arteria.cdc.postgres  (future: PostgreSQL `pgoutput` logical replication)
    mariadb/                      arteria.cdc.mariadb   (future: MariaDB binlog + native MariaDB GTID)
  hydrate/                        CDC-specific consumer hydration adapters (optional; generic clients live in ../arteria)
    blood/                        arteria.cdc.hydrate (Blood hydration lib: inline + Kvrocks ref)
    dotnet/
      Arteria.Cdc.Client/         C# (`net10.0`) CDC hydration lib over generic `Arteria.Client.CSharp`
      Arteria.Cdc.Wolverine/      C# (`net10.0`, `WolverineFx`) `UseArteriaCdc` adapter over generic `Arteria.Wolverine.CSharp`
      Arteria.Cdc.Tests/          C# unit + integration tests (inline, ref, chunked MGET, Wolverine dispatch)
  engine/                         arteria.cdc.main (CLI & daemon)
    package.blood
    config.blood                  TOML config via `pkg/toml` + env secrets via `pkg/config`
    metrics.blood                 Prometheus metrics via `pkg/metrics`
    main.blood                    `arteria-cdc {check, snapshot, run, status, rewind, blobd}`
  deploy/
    arteria-cdc.toml
    arteria.toml
    Dockerfile
    compose/                      local SQL Server, MongoDB (replica set), Kvrocks, Arteria (plus future PG/MariaDB)
```

### Key Blood design rules for `arteria-cdc`

- **Separate repository boundary:** `arteria-cdc` lives in its own repo so `arteria` stays pure Blood with zero C database drivers (`msodbcsql18`, `libmongoc`, `libmariadb`). Reference `../arteria/client/blood` by path during Stage 1–2 development, then pin a tagged git ref in `package.lock`.
- **Linear resources:** `KvStore`, `CdcSource` connections, and `arteria.client.Client` are `linear struct`s — compile-time enforcement that every DB/KV/broker handle is closed cleanly on exit or error.
- **No FFI in `core/`:** keep `arteria.cdc.core` capability-clean (`caps: []`) so all codec, key-encoding, `(3,4)` pairing, TOAST handling, and crash-recovery state-machine tests run in milliseconds without containers.
- **Built-in Blood ecosystem reuse:** `std.compress` (zstd), `pkg/kv`, `pkg/redis`, `pkg/pg`, `pkg/http`, `pkg/toml`, `pkg/config`, `pkg/metrics`, `pkg/log`, `pkg/otel.http`, `pkg/schedule`, `pkg/verify`, plus `arteria.client` by path/git dependency.
- **Topic layout:** one topic per table (or per consumer domain), e.g. `cdc.siscred.orders` — never cram all tables of a database into one 8-partition `ordered` topic (remember Arteria `ordered` = 1 in-flight per partition).

---

## Stage 3 — Prepare DB Plugins (v1: SQL Server + MongoDB)

Every DB plugin implements the same `CdcSource` contract in `core/source.blood`:
- `validate()` — verify DB permissions, CDC/replication settings, primary keys / `_id`, retention settings.
- `snapshot(table_or_collection, sink)` — consistent PK/`_id`-chunked snapshot (`op = "r"`). On crash in v1, restart the interrupted table/collection cleanly; in v2, support DBLog watermark incremental snapshots for multi-million-row tables.
- `poll_batch(from_pos, max_events, max_bytes, max_wait_ms) -> Batch` — ordered changes + new `Position`.
- `acknowledge(pos)` — advance source feedback (no-op for SQL Server / MongoDB / MariaDB; `confirmed_flush_lsn` for PostgreSQL).

### Plugin 1: SQL Server (`plugins/sqlserver`, first target: `Siscred.DB`)

Matches the existing `dm-tec-int-debezium-enterprise-siscred.con` architecture ("Consulta Tabelas CDC SSL/TLS"):
- **Driver strategy in Blood:** SQL Server uses the **TDS 7.4+** wire protocol over TLS 1.2/1.3. Rather than writing a full TDS + TLS + NTLM/Kerberos client from scratch in v1, wrap **`unixODBC` + Microsoft `msodbcsql18`** (or `FreeTDS` `libct`) via a thin, isolated Blood C-FFI module (`allow_ffi: true` confined strictly to `plugins/sqlserver/`). This gives audited OpenSSL TLS, SQL Server auth, exact `DECIMAL`/`DATETIMEOFFSET`/`BINARY(10)` LSN types, and zero protocol-edge surprises.
- **CDC mechanics:**
  - Poll `cdc.<capture_instance>_CT` ordered by `__$start_lsn, __$seqval, __$operation` up to `sys.fn_cdc_get_max_lsn()`.
  - Pair adjacent `__$operation = 3` (before) + `4` (after) with matching `(__$start_lsn, __$seqval)` into one `u` event; never split a `(3, 4)` pair across a batch boundary.
  - Check `checkpoint_lsn >= sys.fn_cdc_get_min_lsn(capture_instance)` on every startup/poll (default SQL Server cleanup is 3 days!) and halt with `RetentionGapError` if behind.
  - Detect second capture instances in `cdc.change_tables` for DDL schema rotation without row loss.
  - Snapshot with `ALLOW_SNAPSHOT_ISOLATION` + `sys.fn_cdc_get_max_lsn()`.

### Plugin 2: MongoDB (`plugins/mongodb` — Change Streams)

MongoDB Change Streams have no DDL schema-drift headaches, every document already has an immutable `_id`, and large BSON documents (up to 16 MiB) fit the hybrid `<= 64 KiB` inline + Kvrocks offload design naturally:
- **Requirements:** Replica Set or Sharded Cluster (oplog enabled, standard on Atlas/production). For strict point-in-time `before`/`after` images, MongoDB 6.0+ with `changeStreamPreAndPostImages: { enabled: true }` on target collections (otherwise `fullDocument: "updateLookup"` + `updateDescription`).
- **Driver strategy in Blood:** wrap **`libmongoc`** (MongoDB Official C Driver) via a thin Blood C-FFI module confined to `plugins/mongodb/` — provides audited OpenSSL TLS, `mongodb+srv://`, SCRAM-SHA-256 / X.509 / AWS IAM auth, Replica Set failover, and `mongoc_database_watch` / `mongoc_collection_watch`.
- **CDC mechanics:**
  - Checkpoint is MongoDB's opaque BSON `resumeToken` (`_id._data`), passed to `resumeAfter` (or `startAfter` after `invalidate`).
  - Canonical key: `<db>.<collection>|<canonical _id>` (ObjectId hex / UUID / string / int).
  - Operation mapping: `insert -> c`, `update`/`replace -> u`, `delete -> d`, `drop`/`rename`/`invalidate ->` explicit lifecycle event/stop.
  - Snapshot: capture `operationTime` from an initial `watch()`/`ping`, scan `find().sort({_id: 1})` with `readConcern: "majority"` + `atClusterTime`, then stream from `startAtOperationTime`.
  - Retention & rewind: bounded by MongoDB's oplog window (`storage.oplogMinRetentionHours`); handle `ChangeStreamHistoryLost` (code `286`) as `RetentionGapError`.
  - Watch out for `BSONObjectTooLarge` (>16 MiB change event) when requesting both `fullDocument` and `fullDocumentBeforeChange` on documents near 16 MiB.

*(Optional plugin isolation: if you prefer zero FFI in the core binary, `CdcSource` can also run out-of-process over a framed stdin/stdout or Unix-socket protocol later — same `ChangeRecord` wire schema.)*

---

## Stage 4 — KV Database Integration & Recommendations

### First: Hybrid (`inline_max_bytes = 64 KiB`) vs Always-KV (`inline_max_bytes = 0`)

- **Strongly recommended default: Hybrid (`inline_max_bytes = 65536`).**
  - Compressing normal CDC rows with `zstd` shrinks JSON 3x–6x (a 1.5 KiB row becomes ~300–450 B).
  - Storing 7 days of 500 events/s × 400 B directly in Arteria's sequential segment log on AWS `gp3` EBS is ~121 GB (**~$10/month**, $0 per-request fees, zero extra network hops).
  - The KV database then handles: **(a) checkpoints, leases, snapshot state** and **(b) oversized payloads / LOBs > 64 KiB** (or all payloads if you flip `inline_max_bytes = 0`).

### Recommended KV Databases (Ranked for Cost, Durability & Blood Fit)

| Rank | KV Backend | Blood Integration | Durability & TTL | Cost Profile (7–30d CDC) | Best When |
| --- | --- | --- | --- | --- | --- |
| **1** | **Apache Kvrocks** (RocksDB on disk, Redis protocol) | **`pkg/redis` directly** (RESP2/3 pipelined, zero new client!) | Disk-backed RocksDB + WAL + replication + native per-key TTL | **Very low** — EBS disk (~$0.08/GB-mo), tiny RAM footprint, $0/req | You want a shared, network-accessible, disk-backed KV with Redis ergonomics and minimal RAM cost |
| **2** | **Blood `pkg/kv` + `pkg/http` (`arteria-cdc blobd`)** | **100% pure Blood** (`pkg/kv` LSM + WiscKey blobs + `blob_gc`) | Crash-safe WAL + SSTables + WiscKey blob files on EBS | **Lowest possible** — single Blood binary on EBS, zero external DB | You want zero third-party DBs to operate and full control in Blood (single-node / EBS-snapshot HA) |
| **3** | **Microsoft Garnet** (FASTER hybrid RAM + disk, Redis protocol) | **`pkg/redis` directly** | Hybrid log + disk tiering + checkpoints + native TTL | **Very low** — disk-tiered, extremely high throughput | You already run .NET/Azure/AWS Linux containers and want very low-latency RESP + disk tiering |
| **4** | **S3 / MinIO / Garage** (Object store) | `pkg/http` + `pkg/tls.openssl` (SigV4) | 11-nines durability (S3), native lifecycle TTL rules | **Cheapest per GB ($0.023/GB)** *only* for >64 KiB blobs or batched objects; expensive for 1 PUT/small row ($5/M PUTs) | Hybrid mode (`inline_max_bytes = 64 KiB`) where only large LOBs spill to S3, or batched cold archives |
| **5** | **Existing PostgreSQL** (`cdc_checkpoints` + `cdc_blobs` table) | `pkg/pg` | ACID durable, existing backups | **$0 new infra** if you already operate PG | Hybrid mode with low LOB volume and zero desire to add another datastore |

### What to AVOID for 7–30 day CDC payloads

- **Plain Redis / Valkey (RAM-only):** 10x–50x more expensive per GB than EBS disk, and LRU eviction / memory pressure causes silent `cdc_blob_missing` data loss.
- **AWS DynamoDB (for always-offload):** On-demand WCU/RCU charges ($1.25/M 1 KiB writes + reads per consumer) can easily cost **more than AWS MSK** at steady CDC rates, plus a 400 KiB item limit.
- **etcd:** Designed for small cluster config (<8 GiB total, 1.5 MiB max request), never for CDC payloads.

---

## Reliability without broker replication (RPO ≈ 0, RTO ~2–5 min)

Because CDC's **source database is already a durable, replicated log**, Arteria does **not** need Raft or per-message replication. Keep Arteria single-node and layer three simple, zero-broker-complexity protections:

1. **Host failure (0 data loss, ~60s RTO) — EBS `gp3` + Auto Scaling Group (`min=1, max=1`)**
   - EBS `gp3` is already synchronously replicated across multiple storage servers inside its AZ.
   - If the EC2 instance dies, the ASG starts a replacement in the same AZ and reattaches the same EBS volume; Arteria recovers cleanly under `sync = "group"`.
   - **Never put Arteria's `data_dir` on AWS EFS (NFS):** EFS `fsync` latency stalls `sync = "group"` and NFS lock/rename semantics are unsafe for append-only segment logs.

2. **AZ / volume loss (RPO ≈ 0, ~2–5 min RTO) — Async S3 snapshot shipping + source rewind**
   - Run a lightweight external timer/sidecar every **5–15 minutes** calling `arteria ctl snapshot` + `aws s3 sync` to **AWS S3** (Multi-AZ, 11-nines durability, `~$0.023/GB-mo`).
   - Keep Arteria's local disk retention small (**24–48h** via `min_age_ms`), so EBS volumes, snapshots, and restores stay tiny and fast; S3 cheaply retains a **7–30 day** cold archive of sealed segments if historical replay is ever needed.
   - On full AZ/EBS loss, boot Arteria in another AZ, pull the latest S3 snapshot, and replay only the last 5–15 minutes from the source DB:
     - **SQL Server (`Siscred.DB`), MongoDB, & MariaDB:** rewind `arteria-cdc` to the last safe LSN / `resumeToken` / GTID before the snapshot (within SQL Server `_CT` cleanup window, MongoDB oplog window, or MariaDB binlog retention).
     - **PostgreSQL:** lag `confirmed_flush_lsn` behind the LSN covered by the last successful S3 backup (a few minutes of WAL), so PostgreSQL can replay the gap even though logical slots cannot rewind backwards.
   - Store a consumer watermark alongside the producer checkpoint in Kvrocks so recovery knows the exact rewind point without guessing.

3. **Replicated Kvrocks for tiny metadata + LOBs**
   - Under hybrid mode (`<= 64 KiB` inline), Kvrocks only stores checkpoints, leases, watermarks, and occasional `> 64 KiB` LOBs.
   - Running a small 2-node Kvrocks primary/replica (native to Kvrocks) protects checkpoints and offloaded LOBs across AZs at minimal cost.

### Multi-node failover & load-shedding (so messages keep flowing when a node is down or busy)

1. **Multi-node Arteria clients & load-shedding (engine + all Blood/F#/C# consumers):**
   - Both `arteria.client` (Blood) and `Arteria.Client` / `Arteria.Wolverine` / `Arteria.Cdc.Wolverine` (.NET) take a list of broker addresses: `nodes = ["arteria-1:5680", "arteria-2:5680", "arteria-3:5680"]` and start on a **random node** to spread entry-node load evenly.
   - If the active broker node disconnects, misses heartbeats, sends `CLOSE(ShuttingDown)`, or sends **`CLOSE(Busy)`** (load-shedding under high outbox/connection/disk pressure), the client automatically rotates to the next healthy node in `nodes`, replays its declarations and subscriptions, and keeps publishing/consuming with deterministic 16-byte IDs absorbing any in-flight retry.
   - `arteria-cdc` may also trigger entry-node rotation on sustained `Full` responses or confirm latency spikes, strictly **between confirmed batches** (never mid-batch, keeping per-key order and dedup intact).
   - **Cluster routing & ordering caveat (`arteria/docs/cluster.md`):** storage/fsync load is already balanced across cluster nodes by rendezvous hashing on `(topic, partition)`. Switching entry node relieves entry-node CPU/network/outbox pressure, but does **not** bypass a hot partition owner unless that node is drained (`drain = true`) or down — in which case fallback writes keep succeeding on the next node while temporarily relaxing strict per-key order until the owner returns. Choose **multi-node `nodes = [...]`** when continuous availability during a node outage matters most, or **single-node + ASG/EBS/S3** when strict per-key ordering under failure is non-negotiable.

2. **Multi-node Kvrocks failover (engine + consumer hydration libs):**
   - Both `arteria.cdc.kv` (Blood `pkg/redis` wrapper) and `Arteria.Cdc.Client` (`StackExchange.Redis`) accept multiple Kvrocks endpoints (primary + replica, or Sentinel / failover endpoint list).
   - **Consumers** prefer the replica for `GET`/`MGET` and automatically fail over to the surviving node (primary or another replica) if one Kvrocks node goes down.
   - **Engine (`arteria-cdc`)** reconnects to the promoted primary (or retries with backoff without advancing the source checkpoint until writes succeed).

3. **Active/passive `arteria-cdc` engine standby (optional):**
   - Run two `arteria-cdc` instances per source pointing at the same Kvrocks lease key (`cdc:v1:lease:<source-id>`); only the lease holder reads and publishes, and the standby automatically takes over after lease expiry if the active engine host dies.

---

## Stage 5 — Consumer Hydration & Client Libraries (Blood, F#, and C# + Wolverine)

> **Architecture:** generic wire protocol and clients (Blood, F#, C# + Wolverine) live in
> `../arteria` and receive CDC and non-CDC messages identically. `arteria-cdc` owns the producer
> plus the optional CDC hydration adapters in `hydrate/`; apps reference a generic client from
> `arteria` and an adapter here to activate hydration.

Application handlers never deal with KV keys, chunking, `zstd`, or `SHA-256` directly. Hydration lives inside thin, interoperable consumer libraries sharing one cross-language wire & blob contract.

### Retrieval flow & binary blob header

```text
Arteria DELIVER frame
  -> 1. Parse Envelope (v, source, table, op, key, payload.mode)
  -> 2. Optional pre-hydration filter (skip unwanted table/op -> ACK without touching KV)
  -> 3. Resolve compressed bytes:
        - mode == "inline" -> bytes already inside delivery.body (0 KV calls)
        - mode == "ref"    -> Kvrocks GET cdc:v1:blob:<source>:<event_id>
                              (if chunked manifest -> single pipelined MGET for :0..:N-1)
  -> 4. Verify blob header & max uncompressed cap -> zstd decompress -> verify SHA-256 == payload.sha256
  -> 5. Decode ChangeRecord (or typed ChangeRecord<T>) -> run handler
  -> 6. ACK / NACK back to Arteria
```

Fixed binary blob header (stored at `cdc:v1:blob:<source>:<event_id>`, big-endian):
```text
magic: u16 (0x4143 "AC") | version: u8 (1) | codec: u8 (0=none, 1=zstd) | flags: u8 (bit0=chunked)
uncompressed_len: u32    | chunk_count: u16 | reserved: u16
sha256: [u8; 32]         | body: [u8] (compressed bytes, or empty if chunked -> keys ":0"..":N-1")
```

### Consumer library contract (ACL, retries, batching)

- **Never delete blobs on ACK:** other subscriptions, 24–48h replays, and `$dlq` redrives may still read the blob; Kvrocks native TTL (30 days) handles cleanup.
- **Read-only Kvrocks ACL & replica reads:** grant consumers only `GET`/`MGET` on `cdc:v1:blob:*` (no writes, no access to `cdc:v1:offset:*` or `cdc:v1:lease:*`), and point consumers at the **Kvrocks replica** to isolate producer writes.
- **ACK / NACK rules:**
  - Handler `Ok` -> `ACK(tag)`.
  - Kvrocks timeout / connection error -> `NACK(tag)` with retry backoff (never dead-letter immediately on transient KV blips).
  - Blob `Missing` or `SHA-256` mismatch -> increment `cdc_blob_missing_total` and alert loudly; **never ACK** (retry or dead-letter only per explicit policy).
  - Handler exception -> normal Arteria `NACK` backoff -> `$dlq.<subscription>` (which retains the envelope so `arteria ctl dlq redrive` still hydrates from Kvrocks within the 30-day TTL).
- **Multi-node failover built in:** every client lib (`arteria.cdc.hydrate`, `Arteria.Client`, `Arteria.Wolverine`, `Arteria.Cdc.Client`, `Arteria.Cdc.Wolverine`) accepts multi-node `arteria.nodes` and multi-node `kv.endpoints`, rotating automatically when a broker or Kvrocks node goes down.
- **Batch `MGET` (`shared` mode):** when multiple `ref` deliveries arrive together, coalesce them into a single Kvrocks `MGET` round-trip.

### Client libraries to update / build

1. **Blood hydration adapter (`arteria-cdc/hydrate/blood/`, `arteria.cdc.hydrate`)**
   - Uses the generic `arteria.client` package from `../arteria` + Blood `pkg/redis` (Kvrocks `GET`/`MGET`) + `std.compress` (zstd).
   - Exposes `CdcConsumer` with pre-hydration filter callback and `ChangeRecord` handler.

2. **F# generic clients (`../arteria/client/dotnet/Arteria.Client` + `Arteria.Wolverine`)**
   - `Arteria.Client` has `PublishBatchAsync`, `min_age_ms` on `DeclareTopicAsync`, node rotation, etc.
   - `Arteria.Wolverine` has the optional delivery transform/hydration hook so F# Wolverine apps can plug in CDC hydration without duplicating transport code.

3. **C# generic clients and CDC hydration adapters (`net10.0`, `WolverineFx 6.63.0`)**
   - **Generic C# client/Wolverine (`../arteria/client/dotnet/Arteria.Client.CSharp`, `Arteria.Wolverine.CSharp`):** feature parity with the F# client and Wolverine transport, with idiomatic C# APIs (no F# `option`/list leakage).
   - **`arteria-cdc/hydrate/dotnet/Arteria.Cdc.Client`:** CDC models + Kvrocks hydrator over the generic C# `Arteria.Client.CSharp` + `StackExchange.Redis` + `ZstdSharp`, supporting `ChangeRecord` / typed `CdcChange<T>`, pre-hydration filtering, chunked `MGET`, and SHA-256 verification.
   - **`arteria-cdc/hydrate/dotnet/Arteria.Cdc.Wolverine`:** `UseArteriaCdc(...)` adapter over the generic `Arteria.Wolverine.CSharp` transport, hydrating mapped CDC topics before standard C# handlers:
     ```csharp
     public static Task Handle(CdcChange<OrderRow> change, CancellationToken ct)
     ```
   - Supports both plain Arteria messaging and hydrated CDC topics from one C# Wolverine package, with unit + integration tests (`Arteria.Cdc.Tests`) covering inline payloads, Kvrocks `ref` hydration, chunked `MGET`, transient KV retry, missing-blob alerts, and `DeadLetter` routing.

---

## Execution Order

1. **Stage 1 (in `/home/aldo/Projects/arteria`):** implement `min_age_ms` retention floor (24–48h default for CDC), subscription replay command, Phase 0 reliability fixes (`deliver`/`bury` error handling, `Interest.both()`, decoder bounds), and updates to `arteria.client` (Blood), `Arteria.Client`, and `Arteria.Wolverine` (F#).
2. **Stage 2 (in `/home/aldo/Projects/arteria-cdc`):** scaffold the separate Blood workspace, `arteria.cdc.core` (model, envelope, zstd codec, `CdcSource` & `KvStore` traits, pipeline, crash tests), and CLI skeleton.
3. **Stage 3:** build `plugins/sqlserver` first (vertical slice against `Siscred.DB` container + shadow parity with Debezium), then `plugins/mongodb` (Change Streams via `libmongoc`).
4. **Stage 4:** integrate **Apache Kvrocks via Blood `pkg/redis`** (hybrid `<= 64 KiB` inline), wire the `arteria ctl snapshot` -> S3 backup sidecar + rewind drill, benchmark cost vs AWS MSK.
5. **Stage 5:** add feature-matched C# generic clients/Wolverine in `../arteria`, build CDC hydration adapters (`arteria.cdc.hydrate`, `Arteria.Cdc.Client`, `Arteria.Cdc.Wolverine`) in `hydrate/`, migrate consumers, and cut over.
6. **Good to have (as needed):** add **PostgreSQL** and **MariaDB** plugins on the same `CdcSource` contract.

---

## Good to have / Future DB Plugins

### PostgreSQL (`plugins/postgres` — logical replication `pgoutput`)

- **Driver strategy in Blood:** build directly on Blood's **`pkg/pg`** for catalog queries, snapshots, and type codecs (`Numeric`, `Jsonb`, `Timestamptz`, `Uuid`, `Bytea`), plus a `pgoutput` logical replication extension (`replication=database`, `START_REPLICATION SLOT ... LOGICAL`, `CopyBoth`). For audited production TLS, use `pkg/tls.openssl`, a local TLS terminator/WireGuard, or `libpq` via FFI.
- **CDC mechanics:**
  - Decode `Relation`, `Begin`, `Insert`, `Update`, `Delete`, `Truncate`, `Commit`, `Type`.
  - Preserve unchanged **TOASTed columns (`'u'` marker)** explicitly — never silently emit `null`.
  - Handle `PrimaryKeepaliveMessage` + heartbeat table so idle subscribed tables never bloat WAL.
  - Keep `streaming = false` initially; lag `confirmed_flush_lsn` behind the last successful S3 snapshot so AZ-loss recovery stays RPO ≈ 0.

### MariaDB (`plugins/mariadb` — binlog row replication)

- **Driver strategy in Blood:** wrap **`libmariadb`** (`mariadb_rpl_*` official C replication API with audited OpenSSL TLS) via thin FFI confined to `plugins/mariadb/`.
- **CDC mechanics:**
  - Require `binlog_format = ROW`, `binlog_row_image = FULL`, dedicated `server_id`, `mariadb_slave_capability = 4`.
  - Native **MariaDB GTID** (`<domain_id>-<server_id>-<seq_no>`, `GTID_EVENT` 162, `GTID_LIST_EVENT` 163, `ANNOTATE_ROWS_EVENT` 160) — distinct from MySQL 8's `uuid:tx`.
  - Refresh column schemas from `information_schema` on `QUERY_EVENT` (`ALTER TABLE`) and fail closed if columns/types diverge unexpectedly.
  - Monitor `binlog_expire_logs_seconds` lag against maximum outage window.
