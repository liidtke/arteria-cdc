# Integration Test & Benchmark Plan — `arteria-cdc`

Status: Ready for implementation  
Toolchain: Blood `0.0.26` (`blood check`, `blood test`, `blood lint`, `blood build`), .NET `10.0`, Podman `6.x` + `podman compose`  
Scope: End-to-end integration testing and performance benchmarking of `arteria-cdc` across **SQL Server 2022 (CDC)**, **MongoDB 7 (Change Streams)**, **Apache Kvrocks (RESP KV)**, **Arteria broker**, and **consumer hydration (`Arteria.Cdc.Client` / `Arteria.Cdc.Wolverine` + Blood `arteria.cdc.hydrate`)**.

---

## 0. Preflight & Codebase Prerequisites (Fix Before Running Containers)

Before the container stack can execute live end-to-end tests, resolve these concrete gaps identified in the current repo:

1. **Wire live `run` and `snapshot` loops in `engine/` (`engine/main.blood`, `engine/package.blood`)**
   - `arteria-cdc run` and `arteria-cdc snapshot` currently exit with code `3` via `cmd_placeholder(...)` (`engine/main.blood:493-496`).
   - Add `arteria.client` (path dep `../arteria/client/blood` during local dev, then pinned git tag), `arteria.cdc.sqlserver`, and `arteria.cdc.mongodb` to `engine/package.blood`.
   - Implement the live `Publisher` adapter over `arteria.client.Client.publish_batch`, lease acquisition/renewal (`cdc:v1:lease:<source>`), checkpoint load/CAS loop, graceful `SIGTERM` drain, and a Prometheus `/metrics` HTTP listener backed by `engine/metrics.blood`.
2. **Install runtime C drivers in `deploy/Dockerfile` (or `tests/integration/Containerfile.cdc`)**
   - `plugins/sqlserver/sqlserver_shim.c` dynamically `dlopen`s `libodbc.so.2` (`unixODBC` + Microsoft `msodbcsql18`).
   - `plugins/mongodb/mongodb_shim.c` dynamically `dlopen`s `libbson-1.0.so.0` and `libmongoc-1.0.so.0`.
   - The current runtime stage (`opensuse/tumbleweed`) does not install these shared libraries; add `unixODBC`, `msodbcsql18` (with `ACCEPT_EULA=Y`), and `libmongoc-1_0-0` / `libbson-1_0-0` so `dlopen` succeeds at runtime.
   - For fast local dev cycles (matching `../arteria/deploy/Containerfile`), build the host binary with `blood build arteria.cdc.main.main -o deploy/arteria-cdc` and copy it into the Tumbleweed runtime image (same glibc lineage as the openSUSE Tumbleweed host).
3. **Fix container networking & auth mismatches in `deploy/`**
   - `deploy/arteria.toml` binds `127.0.0.1:5680` / `127.0.0.1:5681` and uses relative `data_dir = "data"`. Inside a Podman Compose network, sibling containers cannot reach `127.0.0.1` — bind `0.0.0.0:5680` and `0.0.0.0:5681`, set `data_dir = "/data"` and `backup_dir = "/data/backups"`, and publish only `127.0.0.1:5681:5681` to the host.
   - Align token credentials: `deploy/arteria.toml` currently stores `sha256("secret")`, while `deploy/compose/docker-compose.yml` passes `ARTERIA_CDC_ARTERIA_TOKEN="change-me"`. Generate matching hashes with `arteria hash-token <token>` (one token for `arteria-cdc`, one for test consumers, one admin token).
   - Add `MSSQL_AGENT_ENABLED: "true"` to the `mssql` service! Without SQL Server Agent running, `sp_cdc_enable_table` succeeds but the CDC capture job never populates `cdc.<instance>_CT`.
4. **Workspace static & unit gate (Blood)**
   - Run before any container test:
     ```sh
     blood check && blood test && blood lint
     dotnet test hydrate/dotnet/Arteria.Cdc.Tests
     ```

---

## 1. Test Container Structure with Podman Compose

### 1.1 Directory Layout

```text
tests/integration/
  compose.yml                  # Podman Compose stack (base + ha/s3/bench profiles)
  Containerfile.cdc            # Tumbleweed runtime + unixODBC/msodbcsql18 + libmongoc + arteria-cdc
  config/
    arteria.toml               # Container broker config (sync = "group" default)
    arteria-interval.toml      # Benchmark override (sync = "interval", 100 ms)
    cdc-mssql.toml             # arteria-cdc config for SQL Server source
    cdc-mongo.toml             # arteria-cdc config for MongoDB source
    kvrocks.conf               # Explicit Kvrocks durability & logging settings
  init/
    mssql-init.sql             # Create DB, enable SNAPSHOT ISOLATION + CDC + random test table
    mongo-init.js              # Initiate rs0 + create collection w/ preAndPostImages
  harness/                     # Test & benchmark driver (.NET 10 using generic Arteria.Client.CSharp + Arteria.Cdc.Client hydration + SqlClient + MongoDB.Driver + StackExchange.Redis)
  scripts/
    run-integration.sh         # Build binaries/images, up stack, run verification suite, teardown
    run-bench.sh               # Run benchmark matrix with 200 ms cgroup v2 sampler (--runs 3)
    sample-cgroup.sh           # 200 ms CPU/RSS/IO sampler for podman container cgroups
  results/                     # Git-ignored benchmark outputs (results.json, phases.csv, samples-*.csv, tables.md)
```

### 1.2 Service Topology & Resource Quotas

All services join a single bridge network `cdc-net`. Use named Podman volumes backed by real disk (never `tmpfs`) so `sync = "group"` fsync and RocksDB WAL writes reflect real storage behavior.

| Service | Image / Build | Ports (Host -> Container) | Healthcheck | Cgroup Limits (Bench) | Role |
| --- | --- | --- | --- | --- | --- |
| `mssql` | `mcr.microsoft.com/mssql/server:2022-latest` | `1433:1433` | `sqlcmd -C -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -Q "SELECT 1"` | 4 CPUs / 4 GiB | SQL Server 2022 Developer + SQL Agent (`MSSQL_AGENT_ENABLED=true`) |
| `mssql-init` | `mcr.microsoft.com/mssql-tools` (or `mssql` image) | — | one-shot (`restart: "no"`) | — | Runs `init/mssql-init.sql` after `mssql` is healthy |
| `mongo` | `mongo:7` | `27017:27017` | `mongosh --quiet --eval "db.adminCommand('ping').ok"` | 4 CPUs / 2 GiB | Single-node replica set `rs0` (`--replSet rs0 --bind_ip_all --oplogSize 1024`) |
| `mongo-init` | `mongo:7` | — | one-shot (`restart: "no"`) | — | Runs `init/mongo-init.js` (`rs.initiate` + `changeStreamPreAndPostImages`) |
| `kvrocks` | `apache/kvrocks:2.11.0` | `6666:6666` | `redis-cli -p 6666 PING` returns `PONG` | 4 CPUs / 2 GiB | Primary disk-backed RESP KV store (checkpoints, leases, offloaded blobs) |
| `kvrocks-replica` *(profile `ha`)* | `apache/kvrocks:2.11.0` | `6667:6666` | `redis-cli -p 6666 PING` | 2 CPUs / 1 GiB | Read-only consumer replica & failover target (`SLAVEOF kvrocks 6666`) |
| `minio` *(profile `s3`)* | `minio/minio:latest` | `9000:9000`, `9001:9001` | `curl -sf http://localhost:9000/minio/health/live` | 2 CPUs / 1 GiB | S3 KV backend tests + backup/rewind sidecar drill |
| `arteria` | `arteria:local` (from `../arteria`) | `5680:5680`, `127.0.0.1:5681:5681` | `curl -sf http://localhost:5681/ready` | 6 CPUs / 2 GiB | Arteria message broker (matches `../arteria/bench` 6 CPU / 2 GiB cap) |
| `arteria-cdc-mssql` | `arteria-cdc:local` | `127.0.0.1:9101:9100` (metrics) | `arteria-cdc check` / `/metrics` HTTP 200 | 4 CPUs / 1 GiB | Dedicated CDC engine process for SQL Server (`source.id = "mssql-it"`) |
| `arteria-cdc-mongo` | `arteria-cdc:local` | `127.0.0.1:9102:9100` (metrics) | `arteria-cdc check` / `/metrics` HTTP 200 | 4 CPUs / 1 GiB | Dedicated CDC engine process for MongoDB (`source.id = "mongo-it"`) |

### 1.3 Podman Compose Lifecycle Commands

```sh
# 1. Build Blood binaries on host (fast, uses local Blood 0.0.26 store)
(cd ../arteria && blood build arteria.main -o deploy/arteria)
podman build -t arteria:local -f ../arteria/deploy/Containerfile ../arteria/deploy

blood build arteria.cdc.main.main -o tests/integration/arteria-cdc
podman build -t arteria-cdc:local -f tests/integration/Containerfile.cdc tests/integration

# 2. Bring up base stack (with Podman user socket enabled for compose provider)
systemctl --user start podman.socket
podman compose -f tests/integration/compose.yml up -d --wait

# 3. Optional HA / S3 profiles
podman compose -f tests/integration/compose.yml --profile ha --profile s3 up -d --wait

# 4. Clean teardown (including volumes for reproducible runs)
podman compose -f tests/integration/compose.yml down -v --remove-orphans
```

> **Networking note for MongoDB:** Inside `cdc-net`, `arteria-cdc-mongo` connects via `mongodb://mongo:27017/?replicaSet=rs0`. Host-side test scripts connecting to `127.0.0.1:27017` must pass `?directConnection=true` (or run the test harness inside `cdc-net`) so the driver does not try to resolve the container hostname `mongo`.

---

## 2. Component Configuration

### 2.1 Arteria (`tests/integration/config/arteria.toml`)

```toml
listen = "0.0.0.0:5680"
admin_listen = "0.0.0.0:5681"
data_dir = "/data"
backup_dir = "/data/backups"
sync = "group"                # Override with sync = "interval" for like-for-like bench variant

[limits]
max_inflight = 256
max_credit = 1024
max_frame = 1114112           # 1 MiB body + headers
dedup_window_ms = 600000
dedup_max = 100000

[defaults]
partitions = 8
min_age_ms = 172800000        # 48h replay floor (Stage 1 contract)
max_age_ms = 604800000        # 7d upper bound
segment_bytes = 67108864

[[token]]
name = "arteria-cdc"
sha256 = "<output of: arteria hash-token cdc-it-token>"
publish = ["cdc.*"]
consume = []
declare = true
admin = false

[[token]]
name = "cdc-consumer"
sha256 = "<output of: arteria hash-token consumer-it-token>"
publish = []
consume = ["cdc.*"]
declare = true
admin = false

[[token]]
name = "cdc-admin"
sha256 = "<output of: arteria hash-token admin-it-token>"
publish = []
consume = []
declare = false
admin = true
```

Pre-declared topics (or declared on startup):
- `cdc.mssql-it.dbo.CdcOrders` (`partitions = 8`, `min_age_ms = 172800000`)
- `cdc.mongo-it.orders` (`partitions = 8`, `min_age_ms = 172800000`)

*(Note `core/pipeline.blood` `topic_for`: `<topic_prefix>.<source>.<table>` preserves `[A-Za-z0-9._-]` and maps other bytes to `_`.)*

### 2.2 KV Database — Apache Kvrocks (`tests/integration/config/kvrocks.conf`)

- `--bind 0.0.0.0 --port 6666 --dir /var/lib/kvrocks`
- RocksDB WAL enabled (`rocksdb.write_options.sync yes` for durability verification; compare default async WAL in benchmark notes).
- Verify Lua `EVAL` support for `RespKv.cas` and `RespKv.renew_lease` (`kv/resp.blood`).
- Keyspace verified during tests:
  - Blobs: `cdc:v1:blob:<source>:<event_id>` (+ `:0`..`:N-1` when chunked)
  - Checkpoint: `cdc:v1:checkpoint:<source>`
  - Lease: `cdc:v1:lease:<source>`
  - Snapshot cursor: `cdc:v1:snapshot:<source>:<table>`
  - Rewind audit: `cdc:v1:rewind:<source>`
- Optional `ha` profile: `kvrocks-replica` runs `SLAVEOF kvrocks 6666`; consumers read from `kvrocks-replica:6666,kvrocks:6666`.

### 2.3 SQL Server 2022 (`tests/integration/init/mssql-init.sql`)

Required server/DB settings (validated by `SqlServerSource.validate()` in `plugins/sqlserver/source.blood`):
1. `MSSQL_AGENT_ENABLED=true`, `MSSQL_PID=Developer`, `ACCEPT_EULA=Y`.
2. Create database `CdcTestDb`:
   ```sql
   CREATE DATABASE CdcTestDb;
   ALTER DATABASE CdcTestDb SET ALLOW_SNAPSHOT_ISOLATION ON;
   ALTER DATABASE CdcTestDb SET READ_COMMITTED_SNAPSHOT ON;
   ```
3. Enable DB-level CDC:
   ```sql
   USE CdcTestDb;
   EXEC sys.sp_cdc_enable_db;
   ```
4. Create table `dbo.CdcOrders` (Section 3) and enable table-level CDC:
   ```sql
   EXEC sys.sp_cdc_enable_table
       @source_schema = N'dbo',
       @source_name   = N'CdcOrders',
       @role_name     = NULL,
       @capture_instance = N'dbo_CdcOrders',
       @supports_net_changes = 0;
   ```
5. Tune CDC capture polling interval for responsive integration tests (default is 5 s):
   ```sql
   EXEC sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = 1, @maxtrans = 1000, @maxscans = 10;
   ```
6. Wait until `sys.fn_cdc_get_max_lsn() IS NOT NULL` and `sys.fn_cdc_get_min_lsn(N'dbo_CdcOrders') IS NOT NULL` before starting `arteria-cdc-mssql`.

### 2.4 MongoDB 7 (`tests/integration/init/mongo-init.js`)

1. Initiate single-node replica set `rs0` (`host: "mongo:27017"`), wait for `rs.isMaster().ismaster === true`.
2. Configure oplog minimum retention (`setParameter: { minSnapshotHistoryWindowInSeconds: 300 }`) and `--oplogSize 1024`.
3. Create database `cdc_test` and collection `orders` with pre- and post-images enabled:
   ```js
   db = db.getSiblingDB("cdc_test");
   db.createCollection("orders", {
     changeStreamPreAndPostImages: { enabled: true }
   });
   ```

### 2.5 `arteria-cdc` Configurations

**SQL Server engine (`tests/integration/config/cdc-mssql.toml`):**
```toml
[source]
id = "mssql-it"
kind = "sqlserver"
# Connection string injected via ARTERIA_CDC_SOURCE_URL:
# Driver={ODBC Driver 18 for SQL Server};Server=mssql,1433;Database=CdcTestDb;Uid=sa;Pwd=...;Encrypt=yes;TrustServerCertificate=yes;
table = "dbo.CdcOrders"
capture_instance = "dbo_CdcOrders"

[arteria]
nodes = "arteria:5680"
topic_prefix = "cdc"

[kv]
kind = "resp"
endpoint = "redis://kvrocks:6666"

[pipeline]
inline_max_bytes = 65536
blob_ttl_ms = 2592000000
chunk_size = 262144
max_events = 256
max_bytes = 4194304
poll_wait_ms = 200

[state]
dir = "/var/lib/arteria-cdc/state"
```

**MongoDB engine (`tests/integration/config/cdc-mongo.toml`):**
```toml
[source]
id = "mongo-it"
kind = "mongodb"
# URI injected via ARTERIA_CDC_SOURCE_URL:
# mongodb://mongo:27017/?replicaSet=rs0
mongo_database = "cdc_test"
mongo_collection = "orders"
mongo_full_document = "updateLookup"

[arteria]
nodes = "arteria:5680"
topic_prefix = "cdc"

[kv]
kind = "resp"
endpoint = "redis://kvrocks:6666"

[pipeline]
inline_max_bytes = 65536
blob_ttl_ms = 2592000000
chunk_size = 262144
max_events = 256
max_bytes = 4194304
poll_wait_ms = 200

[state]
dir = "/var/lib/arteria-cdc/state"
```

*(Env secrets: `ARTERIA_CDC_ARTERIA_TOKEN=cdc-it-token`, `ARTERIA_CDC_SOURCE_URL=...`.)*

---

## 3. Random SQL Server Structure & Payload Generator

### 3.1 Schema (`dbo.CdcOrders`)

Designed to exercise composite primary keys, key escaping (`canonical_key`), keyset pagination (`snapshot_page_sql`), lossless type conversion (`plugins/sqlserver/convert.blood`), NULL transitions, and all three payload routing tiers:

```sql
CREATE TABLE dbo.CdcOrders (
    tenant_code     NVARCHAR(32)       NOT NULL,   -- PK part 1 (includes '-', '_', spaces, '&', '=', '%', UTF-8)
    order_id        BIGINT             NOT NULL,   -- PK part 2 (monotonic / random i64)
    external_uid    UNIQUEIDENTIFIER   NOT NULL,   -- Value.Uuid
    is_active       BIT                NOT NULL,   -- Value.Bool
    item_count      INT                NULL,       -- Value.Int / Value.Null
    total_amount    DECIMAL(18, 6)     NOT NULL,   -- Value.Decimal (exact scale, negative & high precision)
    created_at      DATETIMEOFFSET(7)  NOT NULL,   -- Value.Timestamp
    updated_at      DATETIME2(7)       NULL,       -- Value.Timestamp / Value.Null
    checksum_bin    VARBINARY(64)      NULL,       -- Value.Bytes (hex round-trip via sqlserver_shim.c)
    customer_name   NVARCHAR(256)      NOT NULL,   -- Value.Text (quotes, Unicode, JSON-escaped chars)
    metadata_json   NVARCHAR(MAX)      NULL,       -- Variable-size structured/high-entropy payload (Tiers S/M/L)
    attachment_bin  VARBINARY(MAX)     NULL,       -- Binary LOB for chunked KV offload testing
    CONSTRAINT PK_CdcOrders PRIMARY KEY CLUSTERED (tenant_code, order_id)
);
```

### 3.2 Deterministic Seeded Payload Generator (Tiers S / M / L)

Use a seeded PRNG (logged as `SEED=<u64>` so any failure is 100% reproducible).

> **Important zstd compression rule:** Repetitive random English/JSON text compresses 4x–8x with `zstd`, which can accidentally keep a 200 KiB row below `inline_max_bytes = 65536`. For Tier M and Tier L payloads, embed PRNG-generated high-entropy bytes (hex/base64 in `metadata_json` or raw bytes in `attachment_bin`) so **post-zstd compressed size** deterministically lands in the target routing bucket:

| Tier | Target Uncompressed JSON | Target Compressed (zstd) | Expected Envelope Mode | Expected KV Keys |
| --- | --- | --- | --- | --- |
| **Tier S (Inline)** | 0.5 – 4 KiB | 250 B – 2 KiB (`<= 64 KiB`) | `inline` (`payload.blob` hex) | **0** blob keys |
| **Tier M (Single Ref)** | 120 – 220 KiB (incompressible core) | 80 – 190 KiB (`> 64 KiB`, `<= 256 KiB`) | `ref`, `chunked = false`, `chunk_count = 0` | **1** root key (`45 B header + zstd body`) |
| **Tier L (Chunked Ref)** | 700 KiB – 1.2 MiB (incompressible core) | 550 – 950 KiB (`> 256 KiB`) | `ref`, `chunked = true`, `chunk_count = 3..4` | **1 + N** keys (`45 B` root header + `:0`..`:N-1`) |

Edge-case generators included in the random mix:
- Composite PKs containing `tenant_code = "acme & co=100% / são paulo"` -> assert RFC 3986 percent-encoding in `Envelope.key`.
- `DECIMAL(18, 6)` edge values: `-999999999999.999999`, `0.000001`, `12345.670000` -> assert exact text preservation (no float rounding).
- `NULL` <-> non-`NULL` transitions on `item_count`, `updated_at`, `checksum_bin`, `metadata_json`, `attachment_bin`.

---

## 4. Random MongoDB Structure & Payload Generator

### 4.1 Collection Schema (`cdc_test.orders`)

Exercising `plugins/mongodb/logic.blood` (`parse_ejson_value`, `mongo_key`, `normalize_change`, `validate_change_size`):

```json
{
  "_id": { "$oid": "..." },              // Rotated across ObjectId, UUID (BinData 04), string w/ special chars, NumberLong
  "tenant": "tenant-alpha",
  "orderNo": { "$numberLong": "9007199254740993" },
  "amount": { "$numberDecimal": "48291.005000" },
  "active": true,
  "createdAt": { "$date": "2026-12-30T12:00:00.123Z" },
  "traceId": { "$binary": { "base64": "...", "subType": "04" } },
  "rawDigest": { "$binary": { "base64": "...", "subType": "00" } },
  "tags": ["priority", "br-sp", "quote\"here"],
  "customer": {
    "name": "Maria José",
    "address": { "city": "São Paulo", "zip": "01310-100" }
  },
  "items": [ { "sku": "SKU-001", "qty": 3, "unitPrice": { "$numberDecimal": "19.90" } } ],
  "blobPayload": "<high-entropy string / BinData sized for Tier S / M / L>"
}
```

### 4.2 Document Variants & Size Tiers

- **`_id` diversity (25% each):**
  1. `ObjectId` -> key `cdc_test.orders|_id=oid:<24-hex>`
  2. `UUID` (`BinData` subtype `04`) -> key `cdc_test.orders|_id=uu:<canonical-uuid>`
  3. `String` with reserved chars (`"ord/1&k=v%20"`) -> key `cdc_test.orders|_id=s:ord%2F1%26k%3Dv%2520`
  4. `Int64` (`NumberLong`) -> key `cdc_test.orders|_id=i:<n>`
- **Size tiers:** Same Tier S (Inline), Tier M (Single Ref), Tier L (Chunked Ref, ~1–2 MiB) using high-entropy `BinData` / base64 in `blobPayload`.
- **Negative limit test:** Construct a ~10 MiB document with `changeStreamPreAndPostImages` enabled and update it so combined `fullDocument` + `fullDocumentBeforeChange` exceeds 16 MiB (triggering MongoDB code `10334` `BSONObjectTooLarge`), confirming the plugin maps it to `SourceError.Unsupported` without corrupting or advancing the checkpoint.

---

## 5. Operations & End-to-End Verification Matrix (Events + KV)

Every test case below asserts **both** the Arteria stream delivery (via `Arteria.Cdc.Client` / `Arteria.Cdc.Wolverine`) **and** direct Kvrocks state (via RESP client).

### 5.1 Test Suite Matrix

| ID | Category | Operation | Assertions (Arteria Events + KV State) |
| --- | --- | --- | --- |
| **T01** | Preflight | `arteria-cdc check` & `status` for both sources | Exit code `0`, valid config summary, initial `checkpoint=none`, `lease=none`. |
| **T02** | Snapshot (SQL + Mongo) | Pre-seed 500 SQL rows + 500 Mongo docs (mix of Tiers S/M/L); run `arteria-cdc snapshot` | All 500 rows/docs delivered with `op = "r"`, `before = null`, exact lossless values; snapshot cursor key deleted on completion; `cdc:v1:checkpoint:<source>` set to high-watermark LSN / `operationTime`. |
| **T03** | Live `INSERT` (`c`) | Insert 100 random SQL rows + 100 random Mongo docs across Tiers S, M, L | Topic `<prefix>.<source>.<table>`; `op = "c"`; deterministic 16-byte `ArteriaId` matches `event_id` (`hi`/`lo`); Tier S has `mode = "inline"` and **0** KV blob keys; Tier M has `mode = "ref"`, `chunked = false`, 1 KV key with valid 45-byte `"AC"` header + `PTTL > 0`; Tier L has `mode = "ref"`, `chunked = true`, 45-byte root header + `:0..:N-1` chunk keys with `PTTL > 0`. |
| **T04** | Live `UPDATE` (`u`) & `(3,4)` Pairing | Update single cols, `NULL` transitions, Tier S->L growth, Tier L->S shrink; force SQL poll `max_events = 3` across multi-row updates | SQL Server emits **1** `op = "u"` per updated row with exact `before` AND `after`; **zero** split `(3,4)` pairs across batch boundaries. MongoDB `updateOne` and `replaceOne` emit `op = "u"` with full document (+ pre-image when configured). |
| **T05** | Live `DELETE` (`d`) | Delete 50 rows/docs across Tiers S/M/L | `op = "d"`, `after = null`, exact canonical `key`; SQL Server carries `before` image from `_CT` op `1`; MongoDB carries `before` when pre-images enabled. |
| **T06** | Binary Blob & SHA-256 Integrity | Direct RESP `GET`/`MGET` on offloaded keys | Verify exact 45-byte big-endian layout: `magic=0x4143`, `ver=1`, `codec=1`, `flags=0|1`, `uncompressed_len`, `chunk_count`, `reserved=0`, `sha256[32]`; decompress zstd -> `SHA-256(uncompressed) == header.sha256 == envelope.payload.sha256`. |
| **T07** | Consumer Hydration & Wolverine | Consume via `Arteria.Cdc.Client` (`CdcConsumer`, `HydrateBatchAsync`) and `Arteria.Cdc.Wolverine` (`CdcChange<T>`) | Inline messages make **0** KV calls; chunked & multi-ref batches coalesce into **1** `MGET`; pre-hydration `ShouldHydrate` filter ACKs skipped tables/ops with **0** KV calls; **blobs remain in KV after ACK** (verified by a second independent subscription reading the same events). |
| **T08** | Error Handling & DLQ | (a) Stop Kvrocks briefly while consumer hydrates; (b) corrupt 1 byte in a KV blob; (c) delete 1 chunk key | (a) Transient KV error -> consumer NACKs with retry, succeeds when Kvrocks returns, **no DLQ**; (b)/(c) `CdcHashMismatchException` / `CdcBlobMissingException` -> increments `cdc_blob_missing_total`, fires `OnAlert`, **never ACKs**. |
| **T09** | Crash Recovery & Dedup | `podman kill -s KILL arteria-cdc-mssql` (and `-mongo`) during active writes; restart container | Lease expires and is re-acquired; checkpoint CAS prevents regressing; retried messages carry identical deterministic `ArteriaId` (deduped within `dedup_window_ms`); final consumer view matches source DB 100% with zero missing rows. |
| **T10** | Retention Floor & Replay | Pause `sub-replay`, let `sub-live` ACK all events, wait for segment seal, run `arteria ctl replay sub-replay --earliest` | Sealed segments retained because of `min_age_ms`; `sub-replay` re-consumes and hydrates all inline + KV ref events cleanly. |
| **T11** | `rewind` & Audit Trail | Stop engine, run `arteria-cdc rewind --earliest` (and `--from-ms`), inspect KV, restart engine | `cdc:v1:checkpoint:<source>` deleted; `cdc:v1:rewind:<source>` contains valid `RewindAudit` JSON (`previous_checkpoint`, `mode`, `at_ms`); engine re-streams from earliest retained position. |
| **T12** | Source Lifecycle & Fail-Closed | (a) MongoDB collection `drop`/`rename` + `invalidate`; (b) SQL Server second capture instance created; (c) simulated retention gap | (a) Emits `op = "t"` lifecycle marker and clean stop on `invalidate`; (b) Capture-instance rotation surfaced; (c) Retention gap (`RetentionGap` / Mongo `286`) halts without advancing checkpoint. |
| **T13** *(profile `ha`/`s3`)* | Failover & Multi-Backend | (a) Kill primary Kvrocks / rotate endpoints; (b) run `status`/`rewind` + pipeline against `kv.kind = "s3"` (MinIO) and `kv.kind = "embedded"` / `blobd` | Endpoint rotation retries without advancing checkpoint; S3 conditional PUT (`If-None-Match`/`If-Match`) and `x-amz-meta-cdc-expires` behave identically to RESP. |

---

## 6. Benchmark Plan (CPU, Memory, Max msgs/s)

Follow the same measurement discipline as `../arteria/bench/README.md` so results are directly comparable to Arteria's broker benchmarks.

### 6.1 Benchmark Environment & Isolation Rules

- Run on an otherwise idle host; record CPU model, thread count, RAM, kernel, filesystem, and NVMe model in `results.json`.
- Use real disk volumes (never `tmpfs`) for `arteria`, `kvrocks`, `mssql`, and `mongo`.
- Apply explicit container cgroup v2 caps:
  - `arteria`: `6 CPUs / 2048 MiB` (matches `../arteria/bench`)
  - `kvrocks`: `4 CPUs / 2048 MiB`
  - `arteria-cdc-mssql` & `arteria-cdc-mongo`: `4 CPUs / 1024 MiB` (plus optional constrained prod profile: `2 CPUs / 512 MiB`)
  - `mssql` / `mongo`: `4 CPUs / 4096 MiB` (kept out of the broker/CDC resource totals, reported separately so DB bottleneck vs CDC bottleneck is visible).
- Exclude a short **warmup phase** (2,000 events) from reported numbers.
- Execute **`--runs 3`** per scenario and report **median (min–max)** across runs.

### 6.2 Benchmark Scenarios

Run each scenario for **SQL Server** and **MongoDB**, comparing **Hybrid (`inline_max_bytes = 65536`)** vs **Always-KV (`inline_max_bytes = 0`)**, and Arteria **`sync = "group"`** vs **`sync = "interval"`**:

| Scenario | Workload | Primary Metrics |
| --- | --- | --- |
| **B0: Idle Baseline** | 30 s idle after startup + 30 s idle after workload settle | Idle RSS (MiB), thread count, background CPU % per container |
| **B1: Steady Realistic Mix** | 500 msg/s and 2,000 msg/s for 60 s (85% Tier S ~1 KiB, 12% Tier M ~128 KiB, 3% Tier L ~512 KiB) | CPU seconds & avg cores per service, CPU-s per 100k msgs, RSS peak & post-settle, e2e latency p50/p95/p99 (DB commit -> consumer hydrated ACK), compression ratio |
| **B2: Max Throughput — Small Inline** | Bulk-write 100,000 Tier S rows/docs (batched DB writes of 500–1,000) and drain continuously | **Max sustained msgs/s** (publish-confirmed & consumer-hydrated), peak CPU cores, peak RSS, Arteria confirm p50/p99, DB lag |
| **B3: Max Throughput — Hybrid Mixed** | Bulk-write 50,000 mixed rows/docs (80% Tier S, 15% Tier M, 5% Tier L) | **Max msgs/s**, **uncompressed & compressed MB/s**, Kvrocks ops/s & disk writes, peak RSS across `arteria` + `arteria-cdc` + `kvrocks` |
| **B4: Max Throughput — Always-KV (`inline_max_bytes = 0`)** | Bulk-write 25,000 Tier S + Tier M rows/docs with every payload offloaded to Kvrocks | Quantifies KV offload cost delta vs B2/B3 (msgs/s, CPU-s / 100k msgs, Kvrocks IOPS & RAM) |
| **B5: Consumer Backlog Drain** | Publish 50,000 events with consumer offline, then attach 1, 2, and 4 `Arteria.Cdc.Client` consumers (`MGET` batching) | **Max drain msgs/s**, Kvrocks `MGET` latency, consumer CPU & RSS |

### 6.3 Telemetry Collection (200 ms Cgroup v2 Sampler + Metrics)

For each measured container (`arteria`, `arteria-cdc-mssql`, `arteria-cdc-mongo`, `kvrocks`, `mssql`, `mongo`), `scripts/sample-cgroup.sh` resolves the container's cgroup v2 path via `podman inspect --format '{{.State.Pid}}'` -> `/proc/<pid>/cgroup` and samples every **200 ms**:

- **CPU:** `usage_usec`, `user_usec`, `system_usec` from `cpu.stat` (delta across phase = exact CPU seconds, including all child threads/helpers; `avg_cores = cpu_seconds / wall_seconds`; `cpu_s_per_100k = cpu_seconds / (msgs / 100000)`).
- **Memory:** `memory.current`, `memory.peak`, `anon` & `file` from `memory.stat`, plus summed `VmRSS` and `Threads` across all PIDs in `cgroup.procs`.
- **Disk I/O:** `rbytes`, `wbytes`, `rios`, `wios` from `io.stat` (bytes written per message).
- **Engine & Broker Prometheus Metrics (scraped before/after each phase):**
  - `arteria-cdc`: `arteria_cdc_events_published_total`, `arteria_cdc_events_inline_total`, `arteria_cdc_events_offloaded_total`, `arteria_cdc_bytes_uncompressed_total`, `arteria_cdc_bytes_compressed_total`, `arteria_cdc_batch_commit_seconds`, `arteria_cdc_blob_put_failures_total`.
  - `arteria`: `http://127.0.0.1:5681/metrics` (confirm latency histograms, segment bytes, outbox/fsync stats).
  - `kvrocks`: `INFO stats`, `INFO memory`, `INFO rocksdb` (ops/sec, RocksDB compaction & disk usage).

### 6.4 Benchmark Report Format (`tests/integration/results/`)

Emit the same artifact set as `../arteria/bench/`:
- `results.json` — machine-readable summary of all runs, medians, ranges, host info, config snapshot.
- `phases.csv` — one row per `(run, source, mode, scenario, service)`.
- `samples-<scenario>-<run>.csv` — raw 200 ms time-series (`ts_ms, service, cpu_usec, rss_mib, anon_mib, io_wbytes, threads`).
- `tables.md` — human-readable summary tables:

```text
| Scenario / Service | Max msgs/s | MB/s (raw/zstd) | CPU (s) | Avg Cores | CPU-s / 100k | RSS Idle / Peak (MiB) | E2E p50 / p99 (ms) |
```

---

## 7. Pass / Fail Exit Criteria

1. **Zero data loss & exact fidelity:** 100% of snapshot + CRUD rows/documents from both SQL Server and MongoDB match hydrated consumer output field-for-field (including `DECIMAL`, `DATETIMEOFFSET`, `UUID`, `ObjectId`, `VARBINARY`, `NULL`, and special-char PKs).
2. **Durability invariants verified live:**
   - Every `ref` envelope's blob + all chunks exist in Kvrocks before delivery and pass 45-byte header + zstd + SHA-256 checks.
   - Checkpoints never advance on failed confirms or KV write errors.
   - Kill-and-restart (`T09`) produces zero lost events and clean dedup.
3. **Zero leaks / clean linear shutdown:** `SIGTERM` cleanly closes ODBC, libmongoc, Kvrocks, and Arteria handles; RSS stabilizes after settle without unbounded growth across 3 benchmark runs.
4. **Reproducible benchmark baseline:** All 6 benchmark scenarios (`B0`–`B5`) complete 3 runs cleanly under cgroup caps and publish `results.json`, `phases.csv`, `samples-*.csv`, and `tables.md`.
