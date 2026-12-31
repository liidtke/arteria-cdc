// MongoDB fixture helper for run-mongo-retention.sh.
//
// Modes are selected with RET_MODE. The test uses a real collection watch through the engine and
// injects MongoDB error 286 (ChangeStreamHistoryLost) with the server-side `failCommand` failpoint.
// This is explicit driver-error injection: no oplog truncation is performed, but the error travels
// through the real libmongoc change stream -> C shim -> Blood SourceError mapping path.
//
// RET_MODE=seed             create the source collection (with pre/post images) and a seed doc
// RET_MODE=insert           insert one doc (RET_DOC_ID, RET_STATUS)
// RET_MODE=enable-286       enable failCommand returning code 286 on the target aggregate/getMore
// RET_MODE=disable-286      disable the failCommand failpoint

const mode = process.env.RET_MODE;
const dbName = process.env.RET_DB;
const collName = process.env.RET_COLL;
if (!mode || !dbName || !collName) {
  throw new Error("RET_MODE, RET_DB and RET_COLL are required");
}

const target = db.getSiblingDB(dbName);
const collection = target.getCollection(collName);

try {
  if (mode === "seed") {
    target.dropDatabase();
    target.createCollection(collName, {
      changeStreamPreAndPostImages: { enabled: true },
    });
    collection.insertOne({ _id: 1, status: "seed-before-watch" });
    print("RET_FIXTURE_OK seed");
  } else if (mode === "insert") {
    const docId = Number(process.env.RET_DOC_ID || "2");
    const status = process.env.RET_STATUS || "pending";
    collection.insertOne({ _id: docId, status });
    print("RET_FIXTURE_OK insert");
  } else if (mode === "enable-286") {
    // The engine's only aggregate command in `run --once` is the collection watch creation; use
    // alwaysOn so any driver-level command retry also observes 286 until explicitly disabled.
    // Restrict the failpoint to this test's namespace so a reused stack's other engines are not hit.
    const res = db.getSiblingDB("admin").runCommand({
      configureFailPoint: "failCommand",
      mode: "alwaysOn",
      data: {
        failCommands: ["aggregate", "getMore"],
        namespace: `${dbName}.${collName}`,
        errorCode: 286,
        errorLabels: ["NonResumableChangeStreamError"],
      },
    });
    if (!res.ok) {
      throw new Error("configureFailPoint(failCommand=286) failed: " + tojson(res));
    }
    print("RET_FIXTURE_OK enable-286");
  } else if (mode === "disable-286") {
    const res = db.getSiblingDB("admin").runCommand({
      configureFailPoint: "failCommand",
      mode: "off",
    });
    if (!res.ok) {
      throw new Error("disable configureFailPoint failed: " + tojson(res));
    }
    print("RET_FIXTURE_OK disable-286");
  } else {
    throw new Error("unknown RET_MODE: " + mode);
  }
} catch (e) {
  print("RET_FIXTURE_ERROR: " + e);
  quit(1);
}
