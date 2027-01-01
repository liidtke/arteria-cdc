// Dynamic libmongoc/libbson shim for arteria-cdc MongoDB plugin.
//
// Loaded through dlopen/dlsym at runtime, so Blood check/test/build works without MongoDB C
// driver headers/libraries installed. Runtime images install libmongoc-1.0 / libbson-1.0.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdbool.h>
#include <pthread.h>

typedef struct _bson_t bson_t;
typedef struct _mongoc_client_t mongoc_client_t;
typedef struct _mongoc_database_t mongoc_database_t;
typedef struct _mongoc_collection_t mongoc_collection_t;
typedef struct _mongoc_change_stream_t mongoc_change_stream_t;
typedef struct _mongoc_read_prefs_t mongoc_read_prefs_t;

typedef struct {
    uint32_t domain;
    uint32_t code;
    char message[504];
} BsonError;

static void *mongo_lib = NULL;
static void *bson_lib = NULL;
static int libs_ready = 0;
static pthread_once_t libs_once = PTHREAD_ONCE_INIT;

static bool (*p_mongoc_init)(void);
static mongoc_client_t *(*p_mongoc_client_new)(const char *);
static void (*p_mongoc_client_destroy)(mongoc_client_t *);
static bool (*p_mongoc_client_command_simple)(mongoc_client_t *, const char *, const bson_t *, const mongoc_read_prefs_t *, bson_t *, BsonError *);
static mongoc_database_t *(*p_mongoc_client_get_database)(mongoc_client_t *, const char *);
static void (*p_mongoc_database_destroy)(mongoc_database_t *);
static mongoc_change_stream_t *(*p_mongoc_database_watch)(mongoc_database_t *, const bson_t *, const bson_t *);
static mongoc_collection_t *(*p_mongoc_client_get_collection)(mongoc_client_t *, const char *, const char *);
static void (*p_mongoc_collection_destroy)(mongoc_collection_t *);
static mongoc_change_stream_t *(*p_mongoc_collection_watch)(mongoc_collection_t *, const bson_t *, const bson_t *);
static bool (*p_mongoc_change_stream_next)(mongoc_change_stream_t *, const bson_t **);
static bool (*p_mongoc_change_stream_error_document)(mongoc_change_stream_t *, BsonError *, const bson_t **);
static void (*p_mongoc_change_stream_destroy)(mongoc_change_stream_t *);

static bson_t *(*p_bson_new_from_json)(const uint8_t *, ssize_t, BsonError *);
static bson_t *(*p_bson_new)(void);
static void (*p_bson_destroy)(bson_t *);
static char *(*p_bson_as_canonical_extended_json)(const bson_t *, size_t *);
static void (*p_bson_free)(void *);

static void write_err(char *buf, size_t cap, size_t *len, const char *msg) {
    if (!buf || cap == 0) { if (len) *len = 0; return; }
    size_t n = strlen(msg);
    if (n >= cap) n = cap - 1;
    memcpy(buf, msg, n);
    if (len) *len = n;
}

static void write_err_code(char *buf, size_t cap, size_t *len, uint32_t code, const char *msg) {
    char tmp[768];
    snprintf(tmp, sizeof(tmp), "%u: %s", code, msg);
    write_err(buf, cap, len, tmp);
}

static void load_libs_once(void) {
    const char *bson_names[] = {"libbson-1.0.so.0", "libbson-1.0.so", "libbson2.so.2", NULL};
    const char *mongo_names[] = {"libmongoc-1.0.so.0", "libmongoc-1.0.so", "libmongoc2.so.2", NULL};
    void *bson = NULL;
    void *mongo = NULL;
    for (int i = 0; bson_names[i] && !bson; i++) bson = dlopen(bson_names[i], RTLD_NOW | RTLD_LOCAL);
    for (int i = 0; mongo_names[i] && !mongo; i++) mongo = dlopen(mongo_names[i], RTLD_NOW | RTLD_LOCAL);
    if (!bson || !mongo) {
        if (bson) dlclose(bson);
        if (mongo) dlclose(mongo);
        return;
    }
#define LOAD_LIB(lib, var, sym) do { *(void **)(&var) = dlsym((lib), (sym)); if (!var) goto fail; } while (0)
    LOAD_LIB(mongo, p_mongoc_init, "mongoc_init");
    LOAD_LIB(mongo, p_mongoc_client_new, "mongoc_client_new");
    LOAD_LIB(mongo, p_mongoc_client_destroy, "mongoc_client_destroy");
    LOAD_LIB(mongo, p_mongoc_client_command_simple, "mongoc_client_command_simple");
    LOAD_LIB(mongo, p_mongoc_client_get_database, "mongoc_client_get_database");
    LOAD_LIB(mongo, p_mongoc_database_destroy, "mongoc_database_destroy");
    LOAD_LIB(mongo, p_mongoc_database_watch, "mongoc_database_watch");
    LOAD_LIB(mongo, p_mongoc_client_get_collection, "mongoc_client_get_collection");
    LOAD_LIB(mongo, p_mongoc_collection_destroy, "mongoc_collection_destroy");
    LOAD_LIB(mongo, p_mongoc_collection_watch, "mongoc_collection_watch");
    LOAD_LIB(mongo, p_mongoc_change_stream_next, "mongoc_change_stream_next");
    LOAD_LIB(mongo, p_mongoc_change_stream_error_document, "mongoc_change_stream_error_document");
    LOAD_LIB(mongo, p_mongoc_change_stream_destroy, "mongoc_change_stream_destroy");
    LOAD_LIB(bson, p_bson_new_from_json, "bson_new_from_json");
    LOAD_LIB(bson, p_bson_new, "bson_new");
    LOAD_LIB(bson, p_bson_destroy, "bson_destroy");
    // Canonical Extended JSON keeps Int64/Int32/Date/Binary values lossless; relaxed JSON turns
    // Int64 into a double (losing precision above 2^53) and blurs integer widths.
    LOAD_LIB(bson, p_bson_as_canonical_extended_json, "bson_as_canonical_extended_json");
    LOAD_LIB(bson, p_bson_free, "bson_free");
#undef LOAD_LIB
    p_mongoc_init();
    mongo_lib = mongo;
    bson_lib = bson;
    libs_ready = 1;
    return;
fail:
    dlclose(bson);
    dlclose(mongo);
    mongo_lib = NULL;
    bson_lib = NULL;
    libs_ready = 0;
}

static int load_libs(void) {
    pthread_once(&libs_once, load_libs_once);
    return libs_ready;
}

typedef struct {
    mongoc_client_t *client;
} BcdcMongo;

typedef struct {
    mongoc_collection_t *coll;
    mongoc_database_t *database;
    mongoc_change_stream_t *stream;
    // Serialized current event kept when the caller's output buffer was too small. Retrying the
    // next call must return the same event instead of advancing the change stream.
    char *pending_json;
    size_t pending_len;
} BcdcMongoWatch;

static char *make_cstr(const uint8_t *bytes, size_t len) {
    char *out = (char *)malloc(len + 1);
    if (!out) return NULL;
    if (len) memcpy(out, bytes, len);
    out[len] = 0;
    return out;
}

static bool ascii_ieq_n(const char *a, const char *b, size_t n) {
    for (size_t i = 0; i < n; i++) {
        unsigned char ca = (unsigned char)a[i];
        unsigned char cb = (unsigned char)b[i];
        if (ca >= 'A' && ca <= 'Z') ca = (unsigned char)(ca - 'A' + 'a');
        if (cb >= 'A' && cb <= 'Z') cb = (unsigned char)(cb - 'A' + 'a');
        if (ca != cb) return false;
    }
    return true;
}

static bool uri_has_option(const char *uri, const char *name) {
    const char *q = strchr(uri, '?');
    if (!q) return false;
    size_t name_len = strlen(name);
    const char *p = q + 1;
    while (*p) {
        const char *end = strchr(p, '&');
        if (!end) end = p + strlen(p);
        const char *eq = (const char *)memchr(p, '=', (size_t)(end - p));
        size_t key_len = eq ? (size_t)(eq - p) : (size_t)(end - p);
        if (key_len == name_len && ascii_ieq_n(p, name, name_len)) return true;
        if (*end == '\0') break;
        p = end + 1;
    }
    return false;
}

// Default lease_ttl_ms is 30 s; keep driver connect/selection/socket waits strictly below
// lease_ttl_ms / 3 so a hung MongoDB node cannot silently outlive the engine lease.
#define BCDC_MONGO_TIMEOUT_MS "5000"

static char *uri_with_timeouts(const uint8_t *uri, size_t uri_len) {
    char *base = make_cstr(uri, uri_len);
    if (!base) return NULL;
    static const char *const names[] = {
        "serverSelectionTimeoutMS",
        "connectTimeoutMS",
        "socketTimeoutMS",
    };
    static const char *const value = BCDC_MONGO_TIMEOUT_MS;
    size_t value_len = strlen(value);
    bool missing[3] = {false, false, false};
    size_t missing_count = 0;
    size_t add_len = 0;
    for (size_t i = 0; i < 3; i++) {
        if (!uri_has_option(base, names[i])) {
            missing[i] = true;
            missing_count++;
            add_len += 1 + strlen(names[i]) + 1 + value_len;
        }
    }
    if (missing_count == 0) return base;
    size_t base_len = strlen(base);
    bool has_query = strchr(base, '?') != NULL;
    bool trailing_sep = has_query && base_len > 0 &&
                        (base[base_len - 1] == '?' || base[base_len - 1] == '&');
    char *out = (char *)malloc(base_len + add_len + 1);
    if (!out) { free(base); return NULL; }
    memcpy(out, base, base_len);
    size_t pos = base_len;
    bool first = true;
    for (size_t i = 0; i < 3; i++) {
        if (!missing[i]) continue;
        if (!first) {
            out[pos++] = '&';
        } else if (!trailing_sep) {
            out[pos++] = has_query ? '&' : '?';
        }
        first = false;
        size_t name_len = strlen(names[i]);
        memcpy(out + pos, names[i], name_len);
        pos += name_len;
        out[pos++] = '=';
        memcpy(out + pos, value, value_len);
        pos += value_len;
    }
    out[pos] = '\0';
    free(base);
    return out;
}

static int copy_json_out(const char *json, size_t json_len, unsigned char *out, size_t out_cap,
                         size_t *out_len, char *err_buf, size_t err_cap, size_t *err_len) {
    if (out_len) *out_len = json_len;
    if (!out || json_len > out_cap) {
        write_err(err_buf, err_cap, err_len, "output buffer too small");
        return 2;
    }
    memcpy(out, json, json_len);
    return 0;
}

void *blood_cdc_mongo_open(const uint8_t *uri, size_t uri_len, char *err_buf, size_t err_cap, size_t *err_len) {
    if (err_len) *err_len = 0;
    if (!load_libs()) {
        write_err(err_buf, err_cap, err_len, "cannot load libmongoc-1.0 / libbson-1.0");
        return NULL;
    }
    char *uri_c = uri_with_timeouts(uri, uri_len);
    if (!uri_c) { write_err(err_buf, err_cap, err_len, "out of memory"); return NULL; }
    mongoc_client_t *client = p_mongoc_client_new(uri_c);
    free(uri_c);
    if (!client) {
        write_err(err_buf, err_cap, err_len, "mongoc_client_new failed (invalid URI or driver error)");
        return NULL;
    }
    BcdcMongo *h = (BcdcMongo *)calloc(1, sizeof(BcdcMongo));
    if (!h) { p_mongoc_client_destroy(client); write_err(err_buf, err_cap, err_len, "out of memory"); return NULL; }
    h->client = client;
    return h;
}

void blood_cdc_mongo_close(void *handle) {
    BcdcMongo *h = (BcdcMongo *)handle;
    if (!h) return;
    if (h->client && p_mongoc_client_destroy) p_mongoc_client_destroy(h->client);
    free(h);
}

int blood_cdc_mongo_command(void *handle, const uint8_t *db, size_t db_len,
                            const uint8_t *cmd, size_t cmd_len,
                            unsigned char *out, size_t out_cap, size_t *out_len,
                            char *err_buf, size_t err_cap, size_t *err_len) {
    if (out_len) *out_len = 0;
    if (err_len) *err_len = 0;
    BcdcMongo *h = (BcdcMongo *)handle;
    if (!h) { write_err(err_buf, err_cap, err_len, "mongodb connection not open"); return 1; }
    char *db_c = make_cstr(db, db_len);
    if (!db_c) { write_err(err_buf, err_cap, err_len, "out of memory"); return 1; }
    BsonError berr;
    memset(&berr, 0, sizeof(berr));
    bson_t *cmd_bson = p_bson_new_from_json(cmd, (ssize_t)cmd_len, &berr);
    if (!cmd_bson) {
        free(db_c);
        write_err_code(err_buf, err_cap, err_len, berr.code, berr.message[0] ? berr.message : "invalid command JSON");
        return 1;
    }
    bson_t *reply = p_bson_new();
    if (!reply) { p_bson_destroy(cmd_bson); free(db_c); write_err(err_buf, err_cap, err_len, "out of memory"); return 1; }
    memset(&berr, 0, sizeof(berr));
    bool ok = p_mongoc_client_command_simple(h->client, db_c, cmd_bson, NULL, reply, &berr);
    free(db_c);
    if (!ok) {
        p_bson_destroy(reply);
        p_bson_destroy(cmd_bson);
        write_err_code(err_buf, err_cap, err_len, berr.code, berr.message[0] ? berr.message : "command failed");
        return 1;
    }
    size_t json_len = 0;
    char *json = p_bson_as_canonical_extended_json(reply, &json_len);
    p_bson_destroy(reply);
    p_bson_destroy(cmd_bson);
    if (!json) { write_err(err_buf, err_cap, err_len, "command reply serialization failed"); return 1; }
    int rc = copy_json_out(json, json_len, out, out_cap, out_len, err_buf, err_cap, err_len);
    p_bson_free(json);
    return rc;
}

void *blood_cdc_mongo_watch_start(void *handle, const uint8_t *db, size_t db_len,
                                  const uint8_t *coll_name, size_t coll_len,
                                  const uint8_t *opts_json, size_t opts_len,
                                  char *err_buf, size_t err_cap, size_t *err_len) {
    if (err_len) *err_len = 0;
    BcdcMongo *h = (BcdcMongo *)handle;
    if (!h) { write_err(err_buf, err_cap, err_len, "mongodb connection not open"); return NULL; }
    char *db_c = make_cstr(db, db_len);
    char *coll_c = make_cstr(coll_name, coll_len);
    if (!db_c || !coll_c) { free(db_c); free(coll_c); write_err(err_buf, err_cap, err_len, "out of memory"); return NULL; }
    BsonError berr;
    memset(&berr, 0, sizeof(berr));
    const char *opts_src = opts_len ? (const char *)opts_json : "{}";
    size_t opts_src_len = opts_len ? opts_len : 2;
    bson_t *opts = p_bson_new_from_json((const uint8_t *)opts_src, (ssize_t)opts_src_len, &berr);
    if (!opts) {
        free(db_c); free(coll_c);
        write_err_code(err_buf, err_cap, err_len, berr.code, berr.message[0] ? berr.message : "invalid watch options JSON");
        return NULL;
    }
    bson_t *pipeline = p_bson_new_from_json((const uint8_t *)"[]", 2, &berr);
    if (!pipeline) {
        p_bson_destroy(opts); free(db_c); free(coll_c);
        write_err(err_buf, err_cap, err_len, "invalid empty pipeline");
        return NULL;
    }
    mongoc_collection_t *coll = p_mongoc_client_get_collection(h->client, db_c, coll_c);
    free(db_c); free(coll_c);
    if (!coll) {
        p_bson_destroy(pipeline); p_bson_destroy(opts);
        write_err(err_buf, err_cap, err_len, "mongoc_client_get_collection failed");
        return NULL;
    }
    mongoc_change_stream_t *stream = p_mongoc_collection_watch(coll, pipeline, opts);
    p_bson_destroy(pipeline);
    p_bson_destroy(opts);
    if (!stream) {
        p_mongoc_collection_destroy(coll);
        write_err(err_buf, err_cap, err_len, "mongoc_collection_watch failed");
        return NULL;
    }
    BcdcMongoWatch *w = (BcdcMongoWatch *)calloc(1, sizeof(BcdcMongoWatch));
    if (!w) {
        p_mongoc_change_stream_destroy(stream);
        p_mongoc_collection_destroy(coll);
        write_err(err_buf, err_cap, err_len, "out of memory");
        return NULL;
    }
    w->coll = coll;
    w->stream = stream;
    return w;
}

void *blood_cdc_mongo_database_watch_start(void *handle, const uint8_t *db, size_t db_len,
                                           const uint8_t *pipeline_json, size_t pipeline_len,
                                           const uint8_t *opts_json, size_t opts_len,
                                           char *err_buf, size_t err_cap, size_t *err_len) {
    if (err_len) *err_len = 0;
    BcdcMongo *h = (BcdcMongo *)handle;
    if (!h) { write_err(err_buf, err_cap, err_len, "mongodb connection not open"); return NULL; }
    char *db_c = make_cstr(db, db_len);
    if (!db_c) { write_err(err_buf, err_cap, err_len, "out of memory"); return NULL; }
    BsonError berr;
    memset(&berr, 0, sizeof(berr));
    const char *opts_src = opts_len ? (const char *)opts_json : "{}";
    size_t opts_src_len = opts_len ? opts_len : 2;
    bson_t *opts = p_bson_new_from_json((const uint8_t *)opts_src, (ssize_t)opts_src_len, &berr);
    if (!opts) {
        free(db_c);
        write_err_code(err_buf, err_cap, err_len, berr.code, berr.message[0] ? berr.message : "invalid watch options JSON");
        return NULL;
    }
    memset(&berr, 0, sizeof(berr));
    const char *pipeline_src = pipeline_len ? (const char *)pipeline_json : "[]";
    size_t pipeline_src_len = pipeline_len ? pipeline_len : 2;
    bson_t *pipeline = p_bson_new_from_json((const uint8_t *)pipeline_src, (ssize_t)pipeline_src_len, &berr);
    if (!pipeline) {
        p_bson_destroy(opts);
        free(db_c);
        write_err_code(err_buf, err_cap, err_len, berr.code, berr.message[0] ? berr.message : "invalid watch pipeline JSON");
        return NULL;
    }
    mongoc_database_t *database = p_mongoc_client_get_database(h->client, db_c);
    free(db_c);
    if (!database) {
        p_bson_destroy(pipeline);
        p_bson_destroy(opts);
        write_err(err_buf, err_cap, err_len, "mongoc_client_get_database failed");
        return NULL;
    }
    mongoc_change_stream_t *stream = p_mongoc_database_watch(database, pipeline, opts);
    p_bson_destroy(pipeline);
    p_bson_destroy(opts);
    if (!stream) {
        p_mongoc_database_destroy(database);
        write_err(err_buf, err_cap, err_len, "mongoc_database_watch failed");
        return NULL;
    }
    BcdcMongoWatch *w = (BcdcMongoWatch *)calloc(1, sizeof(BcdcMongoWatch));
    if (!w) {
        p_mongoc_change_stream_destroy(stream);
        p_mongoc_database_destroy(database);
        write_err(err_buf, err_cap, err_len, "out of memory");
        return NULL;
    }
    w->database = database;
    w->stream = stream;
    return w;
}

// Returns 0 event (+json), 1 stream error (+code: message), 2 end, 3 output buffer too small.
int blood_cdc_mongo_watch_next(void *watch_handle, unsigned char *out, size_t out_cap, size_t *out_len,
                               char *err_buf, size_t err_cap, size_t *err_len) {
    if (out_len) *out_len = 0;
    if (err_len) *err_len = 0;
    BcdcMongoWatch *w = (BcdcMongoWatch *)watch_handle;
    if (!w) { write_err(err_buf, err_cap, err_len, "watch not open"); return 1; }
    if (w->pending_json) {
        int rc = copy_json_out(w->pending_json, w->pending_len, out, out_cap, out_len, err_buf, err_cap, err_len);
        if (rc == 2) return 3;
        p_bson_free(w->pending_json);
        w->pending_json = NULL;
        w->pending_len = 0;
        return rc == 0 ? 0 : 1;
    }
    const bson_t *doc = NULL;
    bool got = p_mongoc_change_stream_next(w->stream, &doc);
    if (got && doc) {
        size_t json_len = 0;
        char *json = p_bson_as_canonical_extended_json(doc, &json_len);
        if (!json) { write_err(err_buf, err_cap, err_len, "event serialization failed"); return 1; }
        int rc = copy_json_out(json, json_len, out, out_cap, out_len, err_buf, err_cap, err_len);
        if (rc == 2) {
            w->pending_json = json;
            w->pending_len = json_len;
            return 3;
        }
        p_bson_free(json);
        return rc == 0 ? 0 : 1;
    }
    BsonError berr;
    memset(&berr, 0, sizeof(berr));
    const bson_t *reply = NULL;
    bool has_err = p_mongoc_change_stream_error_document(w->stream, &berr, &reply);
    if (has_err) {
        write_err_code(err_buf, err_cap, err_len, berr.code, berr.message[0] ? berr.message : "change stream error");
        return 1;
    }
    return 2;
}

void blood_cdc_mongo_watch_destroy(void *watch_handle) {
    BcdcMongoWatch *w = (BcdcMongoWatch *)watch_handle;
    if (!w) return;
    if (w->pending_json) p_bson_free(w->pending_json);
    if (w->stream) p_mongoc_change_stream_destroy(w->stream);
    if (w->coll) p_mongoc_collection_destroy(w->coll);
    if (w->database) p_mongoc_database_destroy(w->database);
    free(w);
}
