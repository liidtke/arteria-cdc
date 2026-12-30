# SQL Server CDC plugin (`arteria.cdc.sqlserver`)

Implements the SQL Server side of the core CDC contract without FFI in `core/`:

- **Pure logic (`position.blood`, `wire.blood`, `convert.blood`, `pairing.blood`, `retention.blood`, `queries.blood`)**:
  - 10-byte LSN/seqval normalization, ordering and SQL hex literals
  - `cdc.<capture_instance>_CT` polling cursor over `(start_lsn, seqval, operation)`
  - Adjacent `__$operation = 3` (before) + `4` (after) pairing, carrying a trailing before-image
    across batch boundaries so an update is never split in half
  - `RetentionGap` check against `sys.fn_cdc_get_min_lsn` on every startup/poll
  - `cdc.change_tables` capture-instance rotation detection (newer instance pending / active dropped)
  - Snapshot isolation check and keyset-paginated snapshot SQL with validated identifiers/
    literals and lossless SQL Server value types (decimal, datetimeoffset, uuid, varbinary, xml)
  - ODBC `CDC1` result decoding and `ResultSet` -> `ChangeRecord` conversion
- **ODBC FFI (`sqlserver_shim.c`, `ffi.blood`, `source.blood`)**: loads `libodbc.so.2` via
  `dlopen/dlsym` at runtime, so building/testing needs no unixODBC headers or libraries. Runtime
  images install unixODBC + Microsoft `msodbcsql18` (or FreeTDS ODBC) and pass an ODBC connection
  string (including TLS/encryption settings). Exposes `SqlServerSource` (`open`, `validate`,
  `poll_batch`, `snapshot`, `acknowledge`, `close`) as linear `needs { OdbcSys }` methods because
  Blood traits are strictly pure.

Tests: `blood test plugins/sqlserver` (11 deterministic tests, no database required).
Live vertical slice against the compose SQL Server container is the next deployment step.
