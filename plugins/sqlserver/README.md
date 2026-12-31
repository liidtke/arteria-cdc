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
  Blood traits are strictly pure. The shim retains a growable result buffer so results larger than
  the caller's first scratch buffer are copied out without re-executing SQL; the source reuses
  that scratch buffer across queries and resolves column SQL types once per table layout.

Tests: `blood test plugins/sqlserver` (12 deterministic tests, no database required).
Live validation was run against SQL Server 2022 via FreeTDS ODBC: snapshot pagination,
insert/update/delete, `(3,4)` pairing at `max_events=1`, Unicode/typed values, chunked refs,
capture-instance rotation surfacing and retention gaps. Runtime Unicode SQL is sent through wide
ODBC APIs and cells are decoded from UTF-16 to UTF-8 by the shim; wide `SQLGetData` chunk budgets
stay even so multichunk LOBs do not split UTF-16 code units. Tables with LOB columns larger than
64 KiB captured by CDC also require `sp_configure 'max text repl size', -1` (the compose init
script sets it).
