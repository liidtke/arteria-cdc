# MongoDB Change Streams plugin (`arteria.cdc.mongodb`)

Implements the MongoDB side of the core CDC contract:

- **Pure logic (`logic.blood`)**:
  - Relaxed/extended JSON parsing: ObjectId, UUID (including binary subtype 4), numberLong,
    decimal, binary, date, boolean/null/string
  - Canonical MongoDB key `<db>.<collection>|_id=<canonical id>`
  - Operation mapping: `insert -> c`, `update`/`replace -> u`, `delete -> d`;
    `drop`/`rename -> Lifecycle`; `invalidate -> Stop`; benign non-data DDL/index operations
    (`modify`, `create`, `createIndexes`, `dropIndexes`, `dropIndex`, `dropDatabase`,
    `shardCollection`, `refineCollectionShardKey`, `reshardCollection`, `renameCollection`,
    search-index DDL) -> `Skip`, advancing the resume position without emitting a record so the
    engine commits a position-only checkpoint. `dropDatabase` (and skipped DDL) may carry
    `ns.db` without `ns.coll`; unknown data operations still fail closed.
  - Resume-token (`_id`) and `operationTime`/`clusterTime` extraction
  - Watch options (`fullDocument`, resumeAfter/startAfter, startAtOperationTime) and snapshot
    `find` command builder with `readConcern: majority` + `atClusterTime`, `batchSize` and
    `singleBatch: true`; snapshot pages require a closed cursor (`cursor.id == 0`) and otherwise
    kill the cursor and fail closed; the engine resumes with `startAfter` so a checkpointed
    `invalidate` token (collection drop/rename) reopens cleanly
  - Database-level watch config (`MongoConfig.watch_database: bool = false`,
    `MongoConfig.collections: Vec<str> = []`): `collection` is ignored/optional in database
    mode; the optional collection list becomes a safely JSON-escaped
    `[{"$match":{"ns.coll":{"$in":[...]}}}]` pipeline from `database_watch_pipeline_json`.
    Collection watches still require a single collection. Events keep `record.table = ns.coll`,
    so one database cursor/resume token serves all collections; `dropDatabase`/skipped DDL
    (with `ns.db` only) and `invalidate` (no namespace) advance/stop cleanly.
  - Fixed per-watch `maxAwaitTimeMS` without cadence cursor churn: `watch_poll_await_ms` bounds
    `maxAwaitTimeMS` to `min(poll_wait_ms, 100 ms)`. A tailable change-stream `getMore` returns as
    soon as matching documents exist, so data reads are not delayed; partial batches still return
    immediately after the first empty `getMore` (<=100 ms tail), and an idle watch issues at most
    ~10 `getMore`/s on the one shared cursor. `MongoSource.poll_batch` never destroys/recreates a
    healthy watch on Active/Idle transitions (which previously discarded libmongoc's buffered
    batch and re-ran `aggregate` with the full `$match` `$in` pipeline multiple times per partial
    batch); it only resets/reopens on stream error, `invalidate`/`Stop`, or committed-position
    mismatch for retry replay. Watch options include an int32-bounded `batchSize` hint
    (`min(max(max_events, 256), 8192)` when > 0 in `watch_options_json`, default `0` omits it) for
    larger server `aggregate`/`getMore` batches, database-watch pipeline JSON is cached on the
    source handle, and `watch_cadence`/`watch_await_for_cadence` pure helpers remain available.
  - `SnapshotTooOld` (246) fallback: if a paged find with `atClusterTime` fails with 246, that
    page retries with `readConcern: majority` without `atClusterTime` and the cursor persists
    `majority_fallback: true` for later pages (old cursors decode with `false`). The original
    snapshot-start `operationTime` stays in the cursor/watermark so change-stream replay overlaps
    from the initial point; post-fallback pages may see newer data and CDC converges it.
  - Error mapping: structured `MongoError` parsing, `ChangeStreamHistoryLost` (286) ->
    `RetentionGap`, `BSONObjectTooLarge` (10334) -> `Unsupported`, 16 MiB change-size guard
- **libmongoc/libbson FFI (`mongodb_shim.c`, `ffi.blood`, `source.blood`)**: loads
  `libmongoc-1.0`/`libbson-1.0` through `dlopen/dlsym` (`mongoc_collection_watch` and
  `mongoc_database_watch` with `mongoc_client_get_database`/`mongoc_database_destroy`);
  no headers/libraries needed to build or test. Runtime images install the MongoDB C driver.
  Commands and change events use canonical Extended JSON so Int64/UUID/binary/date values remain
  lossless; the watch wrapper caches an event whose serialized form exceeded the caller buffer so
  resizing does not skip events, and destroys the collection/database handle, change stream and
  pending event on both watch types. Blood FFI exposes `watch_start(conn, db, collection, opts)`
  (collection) and `database_watch_start(conn, db, pipeline, opts)` (database); the C symbols are
  `blood_cdc_mongo_watch_start` and `blood_cdc_mongo_database_watch_start`.
  `MongoSource` exposes `open`, `validate` (replica set/sharded check), `poll_batch`, `snapshot`
  (in database mode `snapshot(table, ...)` takes the collection name per call), `acknowledge`,
  `close` as linear `needs { MongoSys }` methods. Event reads reuse a source-owned scratch buffer.

Tests: `blood test plugins/mongodb` (17 deterministic tests, no database required).
Live validation was run against a MongoDB 8.2 replica set: snapshot pagination (including mixed
`_id` BSON types via `$expr`), insert/update/delete with resume-token continuity, ObjectId/UUID/
binary/string/numeric keys and chunked ref hydration. Change streams request
`fullDocumentBeforeChange: "whenAvailable"`, so pre/post-image collections populate `before`; a
~9 MiB update surfaced driver error `10334` mapped to `SourceError.Unsupported`.
