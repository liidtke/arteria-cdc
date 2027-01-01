# SQL Server CDC plugin (`arteria.cdc.sqlserver`)

Implements the SQL Server side of the core CDC contract without FFI in `core/`:

- **Pure logic (`position.blood`, `wire.blood`, `convert.blood`, `pairing.blood`, `retention.blood`, `queries.blood`)**:
  - 10-byte LSN/seqval normalization, ordering and SQL hex literals
  - `cdc.<capture_instance>_CT` polling cursor over `(start_lsn, seqval, operation)`
  - Adjacent `__$operation = 3` (before) + `4` (after) pairing, carrying a trailing before-image
    across batch boundaries so an update is never split in half
  - `RetentionGap` check against `sys.fn_cdc_get_min_lsn` on every startup/poll
  - `cdc.change_tables` capture-instance rotation detection (newer instance pending / active dropped)
  - Snapshot isolation check and keyset-paginated snapshot SQL with validated identifiers,
    type-aware `CONVERT(...)` literals for temporal/uuid/binary keys, and lossless SQL Server
    value types (decimal, datetimeoffset, uuid, varbinary, xml)
  - ODBC `CDC1` result decoding and `ResultSet` -> `ChangeRecord` conversion
- **ODBC FFI (`sqlserver_shim.c`, `ffi.blood`, `source.blood`)**: loads `libodbc.so.2` via
  `dlopen/dlsym` at runtime, so building/testing needs no unixODBC headers or libraries. Runtime
  images install unixODBC + Microsoft `msodbcsql18` (or FreeTDS ODBC) and pass an ODBC connection
  string (including TLS/encryption settings), sets explicit connect/query timeouts below
  `lease_ttl_ms / 3`, and decodes UTF-16 chunks across surrogate-pair boundaries. Exposes
  `SqlServerSource` (`open`, `validate`, `poll_batch`, `snapshot`, `acknowledge`, `close`) as
  linear `needs { OdbcSys }` methods because Blood traits are strictly pure. Multi-page snapshots
  run inside one `SNAPSHOT` isolation transaction per source handle (a fresh handle resuming a
  persisted cursor starts a new snapshot transaction for the remaining pages). The shim retains a
  growable result buffer so results larger than the caller's first scratch buffer are copied out
  without re-executing SQL, then shrinks oversized buffers back to the 64 KiB baseline; the source
  reuses that scratch buffer across queries and resolves column SQL types once per table layout.
  `from` is the authoritative committed checkpoint on every poll; `acknowledge` advances committed
  state only after engine commit so retried batches re-emit uncommitted rows.

### Multi-table source (`multi_source.blood`)

For a 300+ table scheduler, `SqlServerMultiSource` shares one ODBC connection, one
`sys.fn_cdc_get_max_lsn()` query per poll cycle, and one batched metadata query across all
configured tables, while keeping per-table layouts, committed cursors and pending `(3, 4)`
before-image carry-over. It is a linear handle like `SqlServerSource` (`needs { OdbcSys }`).

Hot CT polls (single-table and multi-table, including trailing-`3` follow-ups) run as **cached
prepared statements** (`blood_cdc_sqlserver_poll_prepared`, cached per capture instance on the
ODBC handle) with bound 10-byte binary LSN/seqval parameters (`SQLBindParameter` `SQL_C_BINARY`)
and `TOP (?)`. Their `ORDER BY __$start_lsn, __$command_id, __$seqval, __$operation` matches the
`_CT` clustered index key `(start_lsn, command_id, seqval, operation)` so SQL Server serves an
ordered clustered-index range scan instead of sorting all remaining backlog rows on every poll;
`3`/`4` rows of a pair share `(start_lsn, command_id, seqval)` and `operation` 3 < 4, so emitted
`(start_lsn, seqval, operation)` row order and `(3, 4)` adjacency are identical. ODBC/shim result
buffers keep warm capacity up to 16 MiB (no per-poll shrink to 64 KiB), `rows_to_ct_rows_move`
moves cell strings instead of cloning them, and `Batch.source_rows` lets the engine refund
scheduler budget in CT-row units (`(3, 4)` pairs consume two CT rows per record).

Public API contract:

- `TableDescriptor { table: str, capture_instance: str }`
- `MultiConfig { connection_string: str, source_id: str, tables: Vec<TableDescriptor>,
  metadata_refresh_cycles: u64 = 1 }` (`0` disables automatic refresh; explicit refresh always
  works). `MultiConfig.validate` checks identifiers, non-empty tables and duplicate
  tables/instances.
- `SqlServerMultiSource.open(config: MultiConfig) -> SqlServerMultiSource` connects once,
  reads batched metadata, fails if any configured instance is missing/rotated/pending-rotation
  or `fn_cdc_get_max_lsn()` is NULL, and loads every table layout (columns + primary key).
- `SqlServerMultiSource.validate(mut s)` refreshes metadata, verifies max LSN and snapshot
  isolation; fails closed on any non-active capture status.
- `SqlServerMultiSource.begin_cycle(mut s) -> CycleInfo { max_lsn: str,
  metadata_refreshed: bool, metadata: Vec<TableCaptureStatus> }` queries max LSN once and
  stores it for the cycle. When `metadata_refresh_cycles` is reached it runs one batched
  `cdc.change_tables` + `sys.fn_cdc_get_min_lsn` query and returns per-table statuses.
- `SqlServerMultiSource.refresh_metadata(mut s) -> Vec<TableCaptureStatus>` explicitly runs the
  batched metadata query, updates cached retention floors/statuses and returns one entry per
  table (`CaptureEvent.Active`, `PendingRotation { active, newer }`, `Rotated { from, to }`,
  or `Missing`, plus `selected_instance`, `start_lsn`, `min_lsn`).
- `SqlServerMultiSource.poll_table(mut s, table_index: u64, from: Position,
  max_events: u64, max_bytes: u64) -> Batch` requires a preceding `begin_cycle` and uses the
  cached max LSN + cached `min_lsn` (no per-table max/min LSN query). `from` is authoritative,
  retention gaps fail closed, and `(3, 4)` pairing/carry-over is per table. A table whose
  latest status is non-active fails with `Rejected` instead of polling a stale capture
  instance; the engine can inspect `table_status(index)` and quarantine just that table.
- `SqlServerMultiSource.acknowledge(mut s, table_index: u64, pos: Position)` advances that
  table's committed cursor and mirrors single-source pending carry-over invalidation.
- `SqlServerMultiSource.snapshot_table(mut s, table_index: u64, cursor: Option<Vec<u8>>,
  max_rows: u64) -> SnapshotBatch` reuses the same SNAPSHOT-isolation typed snapshot page logic
  per table on the shared connection (one active snapshot scan at a time).
- `table_count(s)`, `table_descriptor(s, index)`, `table_status(s, index)` accessors and
  `SqlServerMultiSource.close(move s)` (rolls back any open snapshot transaction, disconnects).

Pure helpers for tests: `change_tables_metadata_sql()`, `parse_capture_metadata(rs)`,
`max_lsn_from_result(rs)`, and `detect_table_captures(tables, metadata)`. Single-table
`SqlServerSource` remains unchanged in behavior and API.

Tests: `blood test plugins/sqlserver` (20 deterministic tests, no database required).
Live validation was run against SQL Server 2022 via FreeTDS ODBC: snapshot pagination,
insert/update/delete, `(3,4)` pairing at `max_events=1`, Unicode/typed values, chunked refs,
capture-instance rotation surfacing and retention gaps. Runtime Unicode SQL is sent through wide
ODBC APIs and cells are decoded from UTF-16 to UTF-8 by the shim; wide `SQLGetData` chunk budgets
stay even so multichunk LOBs do not split UTF-16 code units. Tables with LOB columns larger than
64 KiB captured by CDC also require `sp_configure 'max text repl size', -1` (the compose init
script sets it).
