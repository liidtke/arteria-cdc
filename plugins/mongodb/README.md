# MongoDB Change Streams plugin (`arteria.cdc.mongodb`)

Implements the MongoDB side of the core CDC contract:

- **Pure logic (`logic.blood`)**:
  - Relaxed/extended JSON parsing: ObjectId, UUID (including binary subtype 4), numberLong,
    decimal, binary, date, boolean/null/string
  - Canonical MongoDB key `<db>.<collection>|_id=<canonical id>`
  - Operation mapping: `insert -> c`, `update`/`replace -> u`, `delete -> d`;
    `drop`/`rename -> Lifecycle`; `invalidate -> Stop`
  - Resume-token (`_id`) and `operationTime`/`clusterTime` extraction
  - Watch options (`fullDocument`, resumeAfter/startAfter, startAtOperationTime) and snapshot
    `find` command builder with `readConcern: majority` + `atClusterTime`
  - Error mapping: `ChangeStreamHistoryLost` (286) -> `RetentionGap`,
    `BSONObjectTooLarge` (10334) -> `Unsupported`, 16 MiB change-size guard
- **libmongoc/libbson FFI (`mongodb_shim.c`, `ffi.blood`, `source.blood`)**: loads
  `libmongoc-1.0`/`libbson-1.0` through `dlopen/dlsym`; no headers/libraries needed to build or
  test. Runtime images install the MongoDB C driver. `MongoSource` exposes `open`, `validate`
  (replica set/sharded check), `poll_batch`, `snapshot`, `acknowledge`, `close` as linear
  `needs { MongoSys }` methods.

Tests: `blood test plugins/mongodb` (9 deterministic tests, no database required).
