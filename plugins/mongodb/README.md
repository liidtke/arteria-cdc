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
    `find` command builder with `readConcern: majority` + `atClusterTime`; the engine resumes
    with `startAfter` so a checkpointed `invalidate` token (collection drop/rename) reopens cleanly
  - Error mapping: `ChangeStreamHistoryLost` (286) -> `RetentionGap`,
    `BSONObjectTooLarge` (10334) -> `Unsupported`, 16 MiB change-size guard
- **libmongoc/libbson FFI (`mongodb_shim.c`, `ffi.blood`, `source.blood`)**: loads
  `libmongoc-1.0`/`libbson-1.0` through `dlopen/dlsym`; no headers/libraries needed to build or
  test. Runtime images install the MongoDB C driver. Commands and change events use canonical
  Extended JSON so Int64/UUID/binary/date values remain lossless; the watch wrapper caches an
  event whose serialized form exceeded the caller buffer so resizing does not skip events.
  `MongoSource` exposes `open`, `validate` (replica set/sharded check), `poll_batch`, `snapshot`,
  `acknowledge`, `close` as linear `needs { MongoSys }` methods. Change streams cap server
  `maxAwaitTimeMS` at 50 ms so partial batches publish promptly while idle polls loop up to
  `poll_wait_ms`; event reads reuse a source-owned scratch buffer.

Tests: `blood test plugins/mongodb` (9 deterministic tests, no database required).
Live validation was run against a MongoDB 8.2 replica set: snapshot pagination (including mixed
`_id` BSON types via `$expr`), insert/update/delete with resume-token continuity, ObjectId/UUID/
binary/string/numeric keys and chunked ref hydration. Change streams request
`fullDocumentBeforeChange: "whenAvailable"`, so pre/post-image collections populate `before`; a
~9 MiB update surfaced driver error `10334` mapped to `SourceError.Unsupported`.
