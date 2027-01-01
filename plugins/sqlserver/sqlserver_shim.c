// Dynamic unixODBC shim for arteria-cdc SQL Server plugin.
//
// The shim resolves libodbc at runtime through dlopen/dlsym, so building and testing the
// Blood workspace does not require ODBC or msodbcsql18 headers/libraries. Production images
// install unixODBC + msodbcsql18 (see deploy/Dockerfile) and the shim loads them on first use.
//
// FFI result wire format (big-endian):
//   "CDC1" | version u8 (1) | reserved u8 (0) | col_count u16 | row_count u32
//   columns: name_len u16 | name bytes (UTF-8/UTF-8 pass-through from ODBC)
//   rows: cell_count == col_count; each cell: len u32 (0xFFFFFFFF = NULL) | text bytes
// Binary columns are hex-encoded by the shim; other columns use SQL_C_CHAR conversion.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <pthread.h>

typedef void *SQLHANDLE;
typedef short SQLRETURN;
typedef short SQLSMALLINT;
typedef int SQLINTEGER;
typedef unsigned short SQLUSMALLINT;
typedef unsigned long SQLULEN;
typedef long SQLLEN;
typedef unsigned char SQLCHAR;

#define SQL_HANDLE_ENV 1
#define SQL_HANDLE_DBC 2
#define SQL_HANDLE_STMT 3
#define SQL_NULL_HANDLE ((SQLHANDLE)0)
#define SQL_ATTR_ODBC_VERSION 200
#define SQL_OV_ODBC3 3
#define SQL_DRIVER_NOPROMPT 0
#define SQL_ATTR_LOGIN_TIMEOUT 103
// SQL_ATTR_QUERY_TIMEOUT is statement attribute 0 in the ODBC specification.
#define SQL_ATTR_QUERY_TIMEOUT 0
#define SQL_ATTR_CONNECTION_TIMEOUT 113
// Keep ODBC calls strictly below the default engine lease_ttl_ms / 3 (10 s).
#define BCDC_SQL_TIMEOUT_SECONDS 5
#define BCDC_RESULT_BASELINE (64u * 1024u)
#define SQL_NTS (-3)
#define SQL_C_CHAR 1
#define SQL_C_WCHAR (-8)
#define SQL_C_BINARY (-2)
#define SQL_C_SLONG (-16)
#define SQL_INTEGER 4
#define SQL_PARAM_INPUT 1
#define SQL_CLOSE 0
#define SQL_SUCCESS 0
#define SQL_SUCCESS_WITH_INFO 1
#define SQL_NO_DATA 100
#define SQL_ERROR (-1)
#define SQL_NULL_DATA (-1)
#define SQL_NO_TOTAL (-4)
#define SQL_BINARY (-2)
#define SQL_VARBINARY (-3)
#define SQL_LONGVARBINARY (-4)

static void *odbc_lib = NULL;
static int odbc_ready = 0;
static pthread_once_t odbc_once = PTHREAD_ONCE_INIT;
static SQLRETURN (*p_SQLAllocHandle)(SQLSMALLINT, SQLHANDLE, SQLHANDLE *) = NULL;
static SQLRETURN (*p_SQLFreeHandle)(SQLSMALLINT, SQLHANDLE) = NULL;
static SQLRETURN (*p_SQLSetEnvAttr)(SQLHANDLE, SQLINTEGER, void *, SQLINTEGER) = NULL;
static SQLRETURN (*p_SQLDriverConnect)(SQLHANDLE, void *, SQLCHAR *, SQLSMALLINT, SQLCHAR *, SQLSMALLINT, SQLSMALLINT *, SQLUSMALLINT) = NULL;
static SQLRETURN (*p_SQLDriverConnectW)(SQLHANDLE, void *, uint16_t *, SQLSMALLINT, uint16_t *, SQLSMALLINT, SQLSMALLINT *, SQLUSMALLINT) = NULL;
static SQLRETURN (*p_SQLDisconnect)(SQLHANDLE) = NULL;
static SQLRETURN (*p_SQLSetConnectAttr)(SQLHANDLE, SQLINTEGER, void *, SQLINTEGER) = NULL;
static SQLRETURN (*p_SQLSetStmtAttr)(SQLHANDLE, SQLINTEGER, void *, SQLINTEGER) = NULL;
static SQLRETURN (*p_SQLGetDiagRec)(SQLSMALLINT, SQLHANDLE, SQLSMALLINT, SQLCHAR *, SQLINTEGER *, SQLCHAR *, SQLSMALLINT, SQLSMALLINT *) = NULL;
static SQLRETURN (*p_SQLExecDirect)(SQLHANDLE, SQLCHAR *, SQLINTEGER) = NULL;
static SQLRETURN (*p_SQLExecDirectW)(SQLHANDLE, uint16_t *, SQLINTEGER) = NULL;
static SQLRETURN (*p_SQLNumResultCols)(SQLHANDLE, SQLSMALLINT *) = NULL;
static SQLRETURN (*p_SQLDescribeCol)(SQLHANDLE, SQLUSMALLINT, SQLCHAR *, SQLSMALLINT, SQLSMALLINT *, SQLSMALLINT *, SQLULEN *, SQLSMALLINT *, SQLSMALLINT *) = NULL;
static SQLRETURN (*p_SQLFetch)(SQLHANDLE) = NULL;
static SQLRETURN (*p_SQLGetData)(SQLHANDLE, SQLUSMALLINT, SQLSMALLINT, void *, SQLLEN, SQLLEN *) = NULL;
static SQLRETURN (*p_SQLPrepareW)(SQLHANDLE, uint16_t *, SQLINTEGER) = NULL;
static SQLRETURN (*p_SQLExecute)(SQLHANDLE) = NULL;
static SQLRETURN (*p_SQLBindParameter)(SQLHANDLE, SQLUSMALLINT, SQLSMALLINT, SQLSMALLINT, SQLSMALLINT, SQLULEN, SQLSMALLINT, void *, SQLLEN, SQLLEN *) = NULL;
static SQLRETURN (*p_SQLFreeStmt)(SQLHANDLE, SQLUSMALLINT) = NULL;

static void write_err(char *buf, size_t cap, size_t *len, const char *msg) {
    if (!buf || cap == 0) { if (len) *len = 0; return; }
    size_t n = strlen(msg);
    if (n >= cap) n = cap - 1;
    memcpy(buf, msg, n);
    if (len) *len = n;
}

static void load_odbc_once(void) {
    const char *names[] = {"libodbc.so.2", "libodbc.so.1", "libodbc.so", NULL};
    void *lib = NULL;
    for (int i = 0; names[i]; i++) {
        lib = dlopen(names[i], RTLD_NOW | RTLD_LOCAL);
        if (lib) break;
    }
    if (!lib) return;
#define LOAD(fn, sym) do { *(void **)(&fn) = dlsym(lib, sym); if (!fn) goto fail; } while (0)
    LOAD(p_SQLAllocHandle, "SQLAllocHandle");
    LOAD(p_SQLFreeHandle, "SQLFreeHandle");
    LOAD(p_SQLSetEnvAttr, "SQLSetEnvAttr");
    LOAD(p_SQLDriverConnect, "SQLDriverConnect");
    LOAD(p_SQLDriverConnectW, "SQLDriverConnectW");
    LOAD(p_SQLDisconnect, "SQLDisconnect");
    LOAD(p_SQLSetConnectAttr, "SQLSetConnectAttr");
    LOAD(p_SQLSetStmtAttr, "SQLSetStmtAttr");
    LOAD(p_SQLGetDiagRec, "SQLGetDiagRec");
    LOAD(p_SQLExecDirect, "SQLExecDirect");
    LOAD(p_SQLExecDirectW, "SQLExecDirectW");
    LOAD(p_SQLNumResultCols, "SQLNumResultCols");
    LOAD(p_SQLDescribeCol, "SQLDescribeCol");
    LOAD(p_SQLFetch, "SQLFetch");
    LOAD(p_SQLGetData, "SQLGetData");
    LOAD(p_SQLPrepareW, "SQLPrepareW");
    LOAD(p_SQLExecute, "SQLExecute");
    LOAD(p_SQLBindParameter, "SQLBindParameter");
    LOAD(p_SQLFreeStmt, "SQLFreeStmt");
#undef LOAD
    odbc_lib = lib;
    odbc_ready = 1;
    return;
fail:
    dlclose(lib);
    odbc_lib = NULL;
    odbc_ready = 0;
}

static int load_odbc(void) {
    pthread_once(&odbc_once, load_odbc_once);
    return odbc_ready;
}

// Cached column metadata and the pre-encoded CDC1 header for one prepared statement. Built once
// per statement so steady-state polls avoid SQLNumResultCols/SQLDescribeCol and per-poll
// allocations for column names/types.
typedef struct {
    SQLSMALLINT ncols;
    SQLSMALLINT *types;
    unsigned char *header;
    size_t header_len;
    int ready;
} BcdcResultMeta;

static void free_result_meta(BcdcResultMeta *m) {
    if (!m) return;
    free(m->types);
    free(m->header);
    m->types = NULL;
    m->header = NULL;
    m->ncols = 0;
    m->header_len = 0;
    m->ready = 0;
}

// Prepared CT poll statement cached per capture instance on one connection. Bound parameter
// buffers live on the heap entry so their addresses stay stable for the statement's lifetime.
typedef struct BcdcPrep {
    struct BcdcPrep *next;
    char *ci;
    SQLHANDLE stmt;
    int32_t top_val;
    unsigned char max_lsn[10];
    unsigned char from_lsn[10];
    unsigned char from_seq[10];
    int32_t op_val;
    SQLLEN ind_top;
    SQLLEN ind_bin;
    SQLLEN ind_op;
    BcdcResultMeta meta;
} BcdcPrep;

typedef struct {
    SQLHANDLE env;
    SQLHANDLE dbc;
    // Reusable result buffer retained across queries so a result larger than the caller's first
    // buffer can be copied out without re-executing the SQL statement.
    unsigned char *result;
    size_t result_cap;
    size_t result_len;
    int result_ready;
    // Reusable cell text buffer shared by prepared and ad-hoc queries; avoids per-cell malloc.
    unsigned char *cell_data;
    size_t cell_cap;
    BcdcPrep *prep_buckets[256];
} BcdcConn;

typedef struct {
    SQLHANDLE stmt;
} BcdcStmt;

// Keep warm result buffers up to 16 MiB so steady-state batches do not shrink to 64 KiB and then
// immediately reallocate/grow on the next poll. Only extreme outliers shrink back to baseline.
#define BCDC_RESULT_MAX_KEEP (16u * 1024u * 1024u)

static void shrink_result(BcdcConn *c) {
    if (c->result && c->result_cap > BCDC_RESULT_MAX_KEEP) {
        unsigned char *nbuf = (unsigned char *)realloc(c->result, BCDC_RESULT_BASELINE);
        if (nbuf) {
            c->result = nbuf;
            c->result_cap = BCDC_RESULT_BASELINE;
        }
    }
}

static void append_diag(SQLSMALLINT htype, SQLHANDLE handle, char *buf, size_t cap, size_t *len) {
    SQLCHAR state[6];
    SQLINTEGER native = 0;
    SQLCHAR msg[512];
    SQLSMALLINT msglen = 0;
    if (!p_SQLGetDiagRec) {
        write_err(buf, cap, len, "ODBC diagnostic unavailable");
        return;
    }
    SQLRETURN r = p_SQLGetDiagRec(htype, handle, 1, state, &native, msg, (SQLSMALLINT)(sizeof(msg) - 1), &msglen);
    if (r == SQL_SUCCESS || r == SQL_SUCCESS_WITH_INFO) {
        msg[msglen < (SQLSMALLINT)(sizeof(msg) - 1) ? msglen : (SQLSMALLINT)(sizeof(msg) - 1)] = 0;
        char tmp[640];
        snprintf(tmp, sizeof(tmp), "ODBC %s: %s", (char *)state, (char *)msg);
        write_err(buf, cap, len, tmp);
    } else {
        write_err(buf, cap, len, "ODBC operation failed");
    }
}

typedef struct {
    unsigned char *buf;
    size_t cap;
    size_t len;
    int oom;
} Writer;

static int w_reserve(Writer *w, size_t n) {
    if (w->oom) return 0;
    if (n > (size_t)-1 - w->len) { w->oom = 1; return 0; }
    size_t need = w->len + n;
    if (need > w->cap) {
        size_t cap = w->cap ? w->cap : 4096;
        while (cap < need) {
            if (cap > (size_t)-1 / 2) { cap = need; break; }
            cap *= 2;
        }
        unsigned char *nbuf = (unsigned char *)realloc(w->buf, cap);
        if (!nbuf) { w->oom = 1; return 0; }
        w->buf = nbuf;
        w->cap = cap;
    }
    w->len = need;
    return 1;
}
static void w_u8(Writer *w, uint8_t v) {
    if (w_reserve(w, 1)) w->buf[w->len - 1] = v;
}
static void w_u16(Writer *w, uint16_t v) {
    if (w_reserve(w, 2)) { size_t at = w->len - 2; w->buf[at] = (unsigned char)(v >> 8); w->buf[at + 1] = (unsigned char)(v & 0xff); }
}
static void w_u32(Writer *w, uint32_t v) {
    if (w_reserve(w, 4)) { size_t at = w->len - 4; w->buf[at] = (unsigned char)(v >> 24); w->buf[at + 1] = (unsigned char)((v >> 16) & 0xff); w->buf[at + 2] = (unsigned char)((v >> 8) & 0xff); w->buf[at + 3] = (unsigned char)(v & 0xff); }
}
static void w_bytes(Writer *w, const void *p, size_t n) {
    if (n && w_reserve(w, n)) memcpy(w->buf + w->len - n, p, n);
}

// Populates `m` with column types and the exact CDC1 column header once per prepared statement.
static int ensure_result_meta(SQLHANDLE stmt, BcdcResultMeta *m, char *err_buf, size_t err_cap, size_t *err_len) {
    if (m->ready) return 0;
    SQLSMALLINT ncols = 0;
    if (p_SQLNumResultCols(stmt, &ncols) != SQL_SUCCESS) {
        append_diag(SQL_HANDLE_STMT, stmt, err_buf, err_cap, err_len);
        return -1;
    }
    SQLSMALLINT *types = NULL;
    if (ncols > 0) {
        types = (SQLSMALLINT *)calloc((size_t)ncols, sizeof(SQLSMALLINT));
        if (!types) { write_err(err_buf, err_cap, err_len, "out of memory"); return -1; }
    }
    Writer hw = {NULL, 0, 0, 0};
    w_bytes(&hw, "CDC1", 4);
    w_u8(&hw, 1); w_u8(&hw, 0);
    w_u16(&hw, (uint16_t)ncols);
    w_u32(&hw, 0); // row count patched after rows
    for (SQLSMALLINT i = 0; i < ncols && !hw.oom; i++) {
        SQLCHAR name[256];
        SQLSMALLINT namelen = 0, dt = 0, dec = 0, nullable = 0;
        SQLULEN colsize = 0;
        memset(name, 0, sizeof(name));
        SQLRETURN dr = p_SQLDescribeCol(stmt, (SQLUSMALLINT)(i + 1), name, (SQLSMALLINT)(sizeof(name) - 1), &namelen, &dt, &colsize, &dec, &nullable);
        if (dr != SQL_SUCCESS && dr != SQL_SUCCESS_WITH_INFO) {
            append_diag(SQL_HANDLE_STMT, stmt, err_buf, err_cap, err_len);
            free(hw.buf);
            free(types);
            return -1;
        }
        if (namelen < 0) namelen = 0;
        if (namelen > (SQLSMALLINT)(sizeof(name) - 1)) namelen = (SQLSMALLINT)(sizeof(name) - 1);
        name[namelen] = 0;
        types[i] = dt;
        w_u16(&hw, (uint16_t)namelen);
        w_bytes(&hw, name, (size_t)namelen);
    }
    if (hw.oom) {
        write_err(err_buf, err_cap, err_len, "out of memory");
        free(hw.buf);
        free(types);
        return -1;
    }
    m->ncols = ncols;
    m->types = types;
    m->header = hw.buf;
    m->header_len = hw.len;
    m->ready = 1;
    return 0;
}

// Converts UTF-8 to NUL-terminated little-endian UTF-16 (unixODBC SQLWCHAR). Returns NULL on OOM.
static uint16_t *make_wide(const uint8_t *bytes, size_t len, size_t *out_units) {

    uint16_t *out = (uint16_t *)malloc((len + 1) * 2 * sizeof(uint16_t));
    if (!out) return NULL;
    size_t n = 0;
    size_t i = 0;
    while (i < len) {
        uint32_t cp = 0xFFFD;
        unsigned char b = bytes[i];
        if (b < 0x80) {
            cp = b; i += 1;
        } else if ((b & 0xE0) == 0xC0 && i + 1 < len) {
            cp = ((uint32_t)(b & 0x1F) << 6) | (uint32_t)(bytes[i + 1] & 0x3F);
            i += 2;
        } else if ((b & 0xF0) == 0xE0 && i + 2 < len) {
            cp = ((uint32_t)(b & 0x0F) << 12) | ((uint32_t)(bytes[i + 1] & 0x3F) << 6) | (uint32_t)(bytes[i + 2] & 0x3F);
            i += 3;
        } else if ((b & 0xF8) == 0xF0 && i + 3 < len) {
            cp = ((uint32_t)(b & 0x07) << 18) | ((uint32_t)(bytes[i + 1] & 0x3F) << 12) |
                 ((uint32_t)(bytes[i + 2] & 0x3F) << 6) | (uint32_t)(bytes[i + 3] & 0x3F);
            i += 4;
        } else {
            i += 1;
        }
        if (cp > 0x10FFFF) cp = 0xFFFD;
        if (cp >= 0x10000) {
            uint32_t v = cp - 0x10000;
            out[n++] = (uint16_t)(0xD800 | (v >> 10));
            out[n++] = (uint16_t)(0xDC00 | (v & 0x3FF));
        } else {
            out[n++] = (uint16_t)cp;
        }
    }
    out[n] = 0;
    if (out_units) *out_units = n;
    return out;
}

void *blood_cdc_sqlserver_open(const uint8_t *conn_str, size_t conn_str_len, char *err_buf, size_t err_cap, size_t *err_len) {
    if (err_len) *err_len = 0;
    if (!load_odbc()) { write_err(err_buf, err_cap, err_len, "cannot load libodbc.so.2 (install unixODBC + msodbcsql18)"); return NULL; }
    BcdcConn *c = (BcdcConn *)calloc(1, sizeof(BcdcConn));
    if (!c) { write_err(err_buf, err_cap, err_len, "out of memory"); return NULL; }
    if (p_SQLAllocHandle(SQL_HANDLE_ENV, SQL_NULL_HANDLE, &c->env) != SQL_SUCCESS) {
        write_err(err_buf, err_cap, err_len, "SQLAllocHandle(ENV) failed");
        free(c);
        return NULL;
    }
    p_SQLSetEnvAttr(c->env, SQL_ATTR_ODBC_VERSION, (void *)(intptr_t)SQL_OV_ODBC3, 0);
    if (p_SQLAllocHandle(SQL_HANDLE_DBC, c->env, &c->dbc) != SQL_SUCCESS) {
        append_diag(SQL_HANDLE_ENV, c->env, err_buf, err_cap, err_len);
        p_SQLFreeHandle(SQL_HANDLE_ENV, c->env);
        free(c);
        return NULL;
    }
    SQLRETURN lr = p_SQLSetConnectAttr(c->dbc, SQL_ATTR_LOGIN_TIMEOUT, (void *)(intptr_t)BCDC_SQL_TIMEOUT_SECONDS, 0);
    if (lr != SQL_SUCCESS && lr != SQL_SUCCESS_WITH_INFO) {
        append_diag(SQL_HANDLE_DBC, c->dbc, err_buf, err_cap, err_len);
        p_SQLFreeHandle(SQL_HANDLE_DBC, c->dbc);
        p_SQLFreeHandle(SQL_HANDLE_ENV, c->env);
        free(c);
        return NULL;
    }
    // Best-effort connection timeout: not all ODBC drivers implement this ODBC 3.8 attribute.
    (void)p_SQLSetConnectAttr(c->dbc, SQL_ATTR_CONNECTION_TIMEOUT, (void *)(intptr_t)BCDC_SQL_TIMEOUT_SECONDS, 0);
    uint16_t *conn_w = make_wide(conn_str, conn_str_len, NULL);
    if (!conn_w) { write_err(err_buf, err_cap, err_len, "out of memory"); p_SQLFreeHandle(SQL_HANDLE_DBC, c->dbc); p_SQLFreeHandle(SQL_HANDLE_ENV, c->env); free(c); return NULL; }
    uint16_t outw[1024];
    SQLSMALLINT outlen = 0;
    SQLRETURN r = p_SQLDriverConnectW(c->dbc, NULL, conn_w, SQL_NTS, outw, (SQLSMALLINT)(sizeof(outw) / sizeof(outw[0])), &outlen, SQL_DRIVER_NOPROMPT);
    free(conn_w);
    if (r != SQL_SUCCESS && r != SQL_SUCCESS_WITH_INFO) {
        append_diag(SQL_HANDLE_DBC, c->dbc, err_buf, err_cap, err_len);
        p_SQLFreeHandle(SQL_HANDLE_DBC, c->dbc);
        p_SQLFreeHandle(SQL_HANDLE_ENV, c->env);
        free(c);
        return NULL;
    }
    return c;
}

void blood_cdc_sqlserver_close(void *handle) {
    BcdcConn *c = (BcdcConn *)handle;
    if (!c) return;
    for (int b = 0; b < 256; b++) {
        BcdcPrep *p = c->prep_buckets[b];
        while (p) {
            BcdcPrep *next = p->next;
            if (p->stmt && p_SQLFreeHandle) p_SQLFreeHandle(SQL_HANDLE_STMT, p->stmt);
            free_result_meta(&p->meta);
            free(p->ci);
            free(p);
            p = next;
        }
        c->prep_buckets[b] = NULL;
    }
    if (c->dbc) {
        if (p_SQLDisconnect) p_SQLDisconnect(c->dbc);
        if (p_SQLFreeHandle) p_SQLFreeHandle(SQL_HANDLE_DBC, c->dbc);
    }
    if (c->env && p_SQLFreeHandle) p_SQLFreeHandle(SQL_HANDLE_ENV, c->env);
    free(c->result);
    free(c->cell_data);
    free(c);
}

typedef struct {
    unsigned char *data;
    size_t len;
    size_t cap;
} CellBuf;

static int cell_reserve(CellBuf *cb, size_t n) {
    if (n == 0) return 1;
    if (n > (size_t)-1 - cb->len) return 0;
    size_t need = cb->len + n;
    if (need > cb->cap) {
        size_t cap = cb->cap ? cb->cap : 256;
        while (cap < need) {
            if (cap > (size_t)-1 / 2) { cap = need; break; }
            cap *= 2;
        }
        unsigned char *nbuf = (unsigned char *)realloc(cb->data, cap);
        if (!nbuf) return 0;
        cb->data = nbuf;
        cb->cap = cap;
    }
    return 1;
}

static int cell_append(CellBuf *cb, const void *p, size_t n) {
    if (n == 0) return 1;
    if (!cell_reserve(cb, n)) return 0;
    memcpy(cb->data + cb->len, p, n);
    cb->len += n;
    return 1;
}

static int cell_append_hex(CellBuf *cb, const unsigned char *p, size_t n) {
    if (n == 0) return 1;
    if (n > (size_t)-1 / 2) return 0;
    size_t need = n * 2;
    if (!cell_reserve(cb, need)) return 0;
    static const char hex[] = "0123456789abcdef";
    unsigned char *dst = cb->data + cb->len;
    for (size_t i = 0; i < n; i++) {
        dst[i * 2] = (unsigned char)hex[p[i] >> 4];
        dst[i * 2 + 1] = (unsigned char)hex[p[i] & 15];
    }
    cb->len += need;
    return 1;
}

static int is_binary_type(SQLSMALLINT t) { return t == SQL_BINARY || t == SQL_VARBINARY || t == SQL_LONGVARBINARY; }

// Appends one Unicode scalar as UTF-8.
static int append_utf8(CellBuf *cb, uint32_t cp) {
    unsigned char b[4];
    size_t n = 0;
    if (cp <= 0x7F) {
        b[0] = (unsigned char)cp; n = 1;
    } else if (cp <= 0x7FF) {
        b[0] = (unsigned char)(0xC0 | (cp >> 6));
        b[1] = (unsigned char)(0x80 | (cp & 0x3F)); n = 2;
    } else if (cp <= 0xFFFF) {
        b[0] = (unsigned char)(0xE0 | (cp >> 12));
        b[1] = (unsigned char)(0x80 | ((cp >> 6) & 0x3F));
        b[2] = (unsigned char)(0x80 | (cp & 0x3F)); n = 3;
    } else {
        b[0] = (unsigned char)(0xF0 | (cp >> 18));
        b[1] = (unsigned char)(0x80 | ((cp >> 12) & 0x3F));
        b[2] = (unsigned char)(0x80 | ((cp >> 6) & 0x3F));
        b[3] = (unsigned char)(0x80 | (cp & 0x3F)); n = 4;
    }
    return cell_append(cb, b, n);
}

// Appends one UTF-16 code unit, carrying a high surrogate in `*pending_high` so a pair
// split across SQLGetData chunks is combined instead of corrupted to two U+FFFDs.
static int append_utf16_code_unit(CellBuf *cb, uint32_t u, uint32_t *pending_high) {
    if (*pending_high != 0) {
        if (u >= 0xDC00 && u <= 0xDFFF) {
            uint32_t cp = 0x10000 + ((*pending_high - 0xD800) << 10) + (u - 0xDC00);
            *pending_high = 0;
            return append_utf8(cb, cp);
        }
        *pending_high = 0;
        if (!append_utf8(cb, 0xFFFD)) return 0;
    }
    if (u >= 0xD800 && u <= 0xDBFF) {
        *pending_high = u;
        return 1;
    }
    if (u >= 0xDC00 && u <= 0xDFFF) u = 0xFFFD;
    return append_utf8(cb, u);
}

// Decodes little-endian UTF-16 code units (unixODBC SQLWCHAR) into UTF-8. A trailing high
// surrogate is left in `*pending_high` for the next chunk or flushed at end of string.
static int append_utf16le_as_utf8(CellBuf *cb, const unsigned char *p, size_t bytes, uint32_t *pending_high) {
    size_t units = bytes / 2;
    for (size_t i = 0; i < units; i++) {
        uint32_t u = (uint32_t)p[i * 2] | ((uint32_t)p[i * 2 + 1] << 8);
        if (!append_utf16_code_unit(cb, u, pending_high)) return 0;
    }
    return 1;
}

// Flushes an unpaired high surrogate at the end of a UTF-16 string as U+FFFD.
static int flush_pending_high(CellBuf *cb, uint32_t *pending_high) {
    if (*pending_high == 0) return 1;
    *pending_high = 0;
    return append_utf8(cb, 0xFFFD);
}

// Fetches one cell as text or null. Non-binary values are read as UTF-16 (`SQL_C_WCHAR`) and
// converted to UTF-8 so NVARCHAR data survives any driver/client charset default.
// Returns 0 ok, -1 odbc error, -2 oom.
static int fetch_cell(BcdcStmt *st, SQLUSMALLINT col, SQLSMALLINT datatype, int *is_null, CellBuf *cb,
                      char *err_buf, size_t err_cap, size_t *err_len) {
    int binary = is_binary_type(datatype);
    SQLSMALLINT ctype = binary ? SQL_C_BINARY : SQL_C_WCHAR;
    // Budget must be even for UTF-16: an odd SQLGetData byte offset splits code units and
    // shifts every subsequent chunk by one byte.
    unsigned char chunk[4098];
    uint32_t pending_high = 0;
    cb->len = 0;
    *is_null = 0;
    int first = 1;
    for (;;) {
        SQLLEN ind = 0;
        SQLRETURN r = p_SQLGetData(st->stmt, col, ctype, chunk, (SQLLEN)(binary ? sizeof(chunk) : sizeof(chunk) - 2), &ind);
        if (r == SQL_NO_DATA) {
            if (first) {
                *is_null = 1;
            } else if (!binary && !flush_pending_high(cb, &pending_high)) {
                return -2;
            }
            return 0;
        }
        if (r != SQL_SUCCESS && r != SQL_SUCCESS_WITH_INFO) {
            append_diag(SQL_HANDLE_STMT, st->stmt, err_buf, err_cap, err_len);
            return -1;
        }
        if (ind == SQL_NULL_DATA) { *is_null = 1; return 0; }
        size_t got = 0;
        if (binary) {
            if (ind >= 0 && (size_t)ind < sizeof(chunk)) got = (size_t)ind;
            else if (r == SQL_SUCCESS && ind >= 0) got = (size_t)ind;
            else got = sizeof(chunk);
            if (!cell_append_hex(cb, chunk, got)) return -2;
        } else {
            // SQL_C_WCHAR call passed BufferLength = sizeof(chunk) - 2 (=4096 bytes). On truncated
            // reads (SQL_SUCCESS_WITH_INFO) the driver fills that budget minus one UTF-16 NUL
            // terminator: 4094 data bytes + 2 terminator bytes. Clamping to 4096 previously included
            // the 2-byte terminator and injected a spurious U+0000 after every 2047 characters.
            size_t data_cap = sizeof(chunk) - 4;
            if (r == SQL_SUCCESS && ind >= 0) {
                got = (size_t)ind;
                if (got > data_cap) got = data_cap;
            } else if (r == SQL_SUCCESS_WITH_INFO) {
                got = data_cap;
            } else {
                size_t cap = data_cap;
                while (got + 1 < cap && (chunk[got] != 0 || chunk[got + 1] != 0)) got += 2;
            }
            got &= ~(size_t)1;
            if (!append_utf16le_as_utf8(cb, chunk, got, &pending_high)) return -2;
        }
        first = 0;
        if (r == SQL_SUCCESS) {
            if (!binary && !flush_pending_high(cb, &pending_high)) return -2;
            return 0;
        }
        if (got == 0 && r == SQL_SUCCESS_WITH_INFO) {
            if (!binary && !flush_pending_high(cb, &pending_high)) return -2;
            return 0;
        }
    }
}

// Serializes the current (already executed) statement result into the retained `c->result`
// `CDC1` buffer and copies into caller `out` when it fits (`0`), or marks pending (`1`). Column
// metadata/header is cached in `meta` (persisted on BcdcPrep for polls); cell text uses the one
// reusable CellBuf stored on the connection. The caller retains ownership of `stmt` (fresh
// statements are freed by `query`; cached prepared statements close their cursor with
// `SQLFreeStmt(SQL_CLOSE)` for reuse).
static int collect_result_cdc1(BcdcConn *c, SQLHANDLE stmt, BcdcResultMeta *meta, uint64_t max_rows,
                               unsigned char *out, size_t out_cap, size_t *out_len,
                               char *err_buf, size_t err_cap, size_t *err_len) {
    c->result_ready = 0;
    int ret = -1;
    BcdcStmt st;
    st.stmt = stmt;
    CellBuf cb = {c->cell_data, 0, c->cell_cap};
    // `w.buf` aliases `c->result`; the single cleanup path below always syncs the pointer and
    // capacity back so realloc movement on an error path can never leave `c->result` dangling.
    Writer w = {NULL, 0, 0, 0};
    int writer_ready = 0;
    uint32_t row_count = 0;

    if (ensure_result_meta(stmt, meta, err_buf, err_cap, err_len) != 0) goto cleanup;
    SQLSMALLINT ncols = meta->ncols;
    w.buf = c->result; w.cap = c->result_cap; w.len = 0; w.oom = 0;
    writer_ready = 1;
    w_bytes(&w, meta->header, meta->header_len);

    if (!w.oom && ncols > 0) {
        uint64_t limit = max_rows == 0 ? 1000000u : max_rows;
        for (;;) {
            if ((uint64_t)row_count >= limit) break;
            SQLRETURN fr = p_SQLFetch(st.stmt);
            if (fr == SQL_NO_DATA) break;
            if (fr != SQL_SUCCESS && fr != SQL_SUCCESS_WITH_INFO) {
                append_diag(SQL_HANDLE_STMT, st.stmt, err_buf, err_cap, err_len);
                goto cleanup;
            }
            for (SQLSMALLINT i = 0; i < ncols; i++) {
                int is_null = 0;
                int cell_rc = fetch_cell(&st, (SQLUSMALLINT)(i + 1), meta->types[i], &is_null, &cb, err_buf, err_cap, err_len);
                if (cell_rc != 0) {
                    if (cell_rc == -2) write_err(err_buf, err_cap, err_len, "out of memory");
                    goto cleanup;
                }
                if (is_null) {
                    w_u32(&w, 0xFFFFFFFFu);
                } else {
                    w_u32(&w, (uint32_t)cb.len);
                    w_bytes(&w, cb.data, cb.len);
                }
                if (w.oom) break;
            }
            if (w.oom) break;
            row_count++;
        }
    }
    if (w.oom) {
        write_err(err_buf, err_cap, err_len, "out of memory");
        goto cleanup;
    }
    c->result_len = w.len;
    if (w.len >= 12) {
        w.buf[8] = (unsigned char)(row_count >> 24);
        w.buf[9] = (unsigned char)((row_count >> 16) & 0xff);
        w.buf[10] = (unsigned char)((row_count >> 8) & 0xff);
        w.buf[11] = (unsigned char)(row_count & 0xff);
    }
    if (out_len) *out_len = w.len;
    if (out && out_cap >= w.len) {
        if (w.len) memcpy(out, w.buf, w.len);
        c->result_ready = 0;
        ret = 0;
    } else {
        c->result_ready = 1;
        ret = 1;
    }

cleanup:
    if (writer_ready) {
        c->result = w.buf;
        c->result_cap = w.cap;
    }
    if (ret != 1) {
        c->result_ready = 0;
        shrink_result(c);
    }
    c->cell_data = cb.data;
    c->cell_cap = cb.cap;
    return ret;
}

int blood_cdc_sqlserver_query(void *handle, const uint8_t *sql, size_t sql_len, uint64_t max_rows,
                              unsigned char *out, size_t out_cap, size_t *out_len,
                              char *err_buf, size_t err_cap, size_t *err_len) {
    if (out_len) *out_len = 0;
    if (err_len) *err_len = 0;
    BcdcConn *c = (BcdcConn *)handle;
    if (!c || !p_SQLExecDirectW || !p_SQLAllocHandle || !p_SQLFreeHandle || !p_SQLSetStmtAttr) {
        write_err(err_buf, err_cap, err_len, "connection not open");
        return -1;
    }
    c->result_ready = 0;
    SQLHANDLE stmt = NULL;
    int ret = -1;
    if (p_SQLAllocHandle(SQL_HANDLE_STMT, c->dbc, &stmt) != SQL_SUCCESS) {
        append_diag(SQL_HANDLE_DBC, c->dbc, err_buf, err_cap, err_len);
        return -1;
    }
    SQLRETURN tr = p_SQLSetStmtAttr(stmt, SQL_ATTR_QUERY_TIMEOUT, (void *)(intptr_t)BCDC_SQL_TIMEOUT_SECONDS, 0);
    if (tr != SQL_SUCCESS && tr != SQL_SUCCESS_WITH_INFO) {
        append_diag(SQL_HANDLE_STMT, stmt, err_buf, err_cap, err_len);
        p_SQLFreeHandle(SQL_HANDLE_STMT, stmt);
        return -1;
    }
    uint16_t *sql_w = make_wide(sql, sql_len, NULL);
    if (!sql_w) { write_err(err_buf, err_cap, err_len, "out of memory"); p_SQLFreeHandle(SQL_HANDLE_STMT, stmt); return -1; }
    SQLRETURN r = p_SQLExecDirectW(stmt, sql_w, SQL_NTS);
    free(sql_w);
    if (r != SQL_SUCCESS && r != SQL_SUCCESS_WITH_INFO && r != SQL_NO_DATA) {
        append_diag(SQL_HANDLE_STMT, stmt, err_buf, err_cap, err_len);
        p_SQLFreeHandle(SQL_HANDLE_STMT, stmt);
        return -1;
    }
    BcdcResultMeta meta = {0};
    ret = collect_result_cdc1(c, stmt, &meta, max_rows, out, out_cap, out_len, err_buf, err_cap, err_len);
    free_result_meta(&meta);
    if (p_SQLFreeHandle) p_SQLFreeHandle(SQL_HANDLE_STMT, stmt);
    return ret;
}

static uint32_t prep_hash_ci(const uint8_t *ci, size_t len) {
    uint32_t h = 2166136261u;
    for (size_t i = 0; i < len; i++) {
        h ^= (uint32_t)ci[i];
        h *= 16777619u;
    }
    return h;
}

static void prep_unlink_and_free(BcdcConn *c, size_t b, BcdcPrep *prev, BcdcPrep *p) {
    if (prev) prev->next = p->next;
    else c->prep_buckets[b] = p->next;
    if (p->stmt && p_SQLFreeHandle) p_SQLFreeHandle(SQL_HANDLE_STMT, p->stmt);
    free_result_meta(&p->meta);
    free(p->ci);
    free(p);
}

// Prepared parameterized CT poll cached per capture instance. SQL text template must contain
// 9 parameter markers in `poll_changes_prepared_sql` order; `max_lsn`/`from_lsn`/`from_seq` are
// 10-byte binary LSN/seqval values. Produces the exact same `CDC1` result as literal CT poll SQL
// while letting SQL Server reuse one cached plan per capture instance across changing cursors.
int blood_cdc_sqlserver_poll_prepared(void *handle,
                                      const uint8_t *ci, size_t ci_len,
                                      const uint8_t *sql, size_t sql_len,
                                      const uint8_t *max_lsn_bin, size_t max_lsn_len,
                                      const uint8_t *from_lsn_bin, size_t from_lsn_len,
                                      const uint8_t *from_seq_bin, size_t from_seq_len,
                                      uint64_t op, uint64_t max_rows,
                                      unsigned char *out, size_t out_cap, size_t *out_len,
                                      char *err_buf, size_t err_cap, size_t *err_len) {
    if (out_len) *out_len = 0;
    if (err_len) *err_len = 0;
    BcdcConn *c = (BcdcConn *)handle;
    if (!c || !p_SQLPrepareW || !p_SQLExecute || !p_SQLBindParameter || !p_SQLFreeStmt || !p_SQLSetStmtAttr) {
        write_err(err_buf, err_cap, err_len, "connection not open");
        return -1;
    }
    if (!ci || ci_len == 0 || !sql || sql_len == 0 || !max_lsn_bin || max_lsn_len != 10
        || !from_lsn_bin || from_lsn_len != 10 || !from_seq_bin || from_seq_len != 10
        || max_rows == 0 || max_rows > 2147483647u) {
        write_err(err_buf, err_cap, err_len, "invalid prepared CT poll arguments");
        return -1;
    }

    size_t b = (size_t)(prep_hash_ci(ci, ci_len) & 255u);
    BcdcPrep *prev = NULL;
    BcdcPrep *p = c->prep_buckets[b];
    while (p && !(strlen(p->ci) == ci_len && memcmp(p->ci, ci, ci_len) == 0)) {
        prev = p;
        p = p->next;
    }

    if (!p) {
        p = (BcdcPrep *)calloc(1, sizeof(BcdcPrep));
        if (!p) { write_err(err_buf, err_cap, err_len, "out of memory"); return -1; }
        p->ci = (char *)malloc(ci_len + 1);
        if (!p->ci) { free(p); write_err(err_buf, err_cap, err_len, "out of memory"); return -1; }
        memcpy(p->ci, ci, ci_len);
        p->ci[ci_len] = 0;
        p->ind_top = 0;
        p->ind_bin = 10;
        p->ind_op = 0;

        if (p_SQLAllocHandle(SQL_HANDLE_STMT, c->dbc, &p->stmt) != SQL_SUCCESS) {
            append_diag(SQL_HANDLE_DBC, c->dbc, err_buf, err_cap, err_len);
            free(p->ci);
            free(p);
            return -1;
        }
        SQLRETURN tr = p_SQLSetStmtAttr(p->stmt, SQL_ATTR_QUERY_TIMEOUT, (void *)(intptr_t)BCDC_SQL_TIMEOUT_SECONDS, 0);
        if (tr != SQL_SUCCESS && tr != SQL_SUCCESS_WITH_INFO) {
            append_diag(SQL_HANDLE_STMT, p->stmt, err_buf, err_cap, err_len);
            p_SQLFreeHandle(SQL_HANDLE_STMT, p->stmt);
            free(p->ci);
            free(p);
            return -1;
        }
        uint16_t *sql_w = make_wide(sql, sql_len, NULL);
        if (!sql_w) {
            write_err(err_buf, err_cap, err_len, "out of memory");
            p_SQLFreeHandle(SQL_HANDLE_STMT, p->stmt);
            free(p->ci);
            free(p);
            return -1;
        }
        SQLRETURN pr = p_SQLPrepareW(p->stmt, sql_w, SQL_NTS);
        free(sql_w);
        if (pr != SQL_SUCCESS && pr != SQL_SUCCESS_WITH_INFO) {
            append_diag(SQL_HANDLE_STMT, p->stmt, err_buf, err_cap, err_len);
            p_SQLFreeHandle(SQL_HANDLE_STMT, p->stmt);
            free(p->ci);
            free(p);
            return -1;
        }
        SQLRETURN br = SQL_SUCCESS;
        br = p_SQLBindParameter(p->stmt, 1, SQL_PARAM_INPUT, SQL_C_SLONG, SQL_INTEGER, 10, 0, &p->top_val, (SQLLEN)sizeof(int32_t), &p->ind_top);
        if (br == SQL_SUCCESS || br == SQL_SUCCESS_WITH_INFO) br = p_SQLBindParameter(p->stmt, 2, SQL_PARAM_INPUT, SQL_C_BINARY, SQL_BINARY, 10, 0, p->max_lsn, 10, &p->ind_bin);
        if (br == SQL_SUCCESS || br == SQL_SUCCESS_WITH_INFO) br = p_SQLBindParameter(p->stmt, 3, SQL_PARAM_INPUT, SQL_C_BINARY, SQL_BINARY, 10, 0, p->from_lsn, 10, &p->ind_bin);
        if (br == SQL_SUCCESS || br == SQL_SUCCESS_WITH_INFO) br = p_SQLBindParameter(p->stmt, 4, SQL_PARAM_INPUT, SQL_C_BINARY, SQL_BINARY, 10, 0, p->from_lsn, 10, &p->ind_bin);
        if (br == SQL_SUCCESS || br == SQL_SUCCESS_WITH_INFO) br = p_SQLBindParameter(p->stmt, 5, SQL_PARAM_INPUT, SQL_C_BINARY, SQL_BINARY, 10, 0, p->from_seq, 10, &p->ind_bin);
        if (br == SQL_SUCCESS || br == SQL_SUCCESS_WITH_INFO) br = p_SQLBindParameter(p->stmt, 6, SQL_PARAM_INPUT, SQL_C_BINARY, SQL_BINARY, 10, 0, p->from_lsn, 10, &p->ind_bin);
        if (br == SQL_SUCCESS || br == SQL_SUCCESS_WITH_INFO) br = p_SQLBindParameter(p->stmt, 7, SQL_PARAM_INPUT, SQL_C_BINARY, SQL_BINARY, 10, 0, p->from_seq, 10, &p->ind_bin);
        if (br == SQL_SUCCESS || br == SQL_SUCCESS_WITH_INFO) br = p_SQLBindParameter(p->stmt, 8, SQL_PARAM_INPUT, SQL_C_SLONG, SQL_INTEGER, 10, 0, &p->op_val, (SQLLEN)sizeof(int32_t), &p->ind_op);
        if (br == SQL_SUCCESS || br == SQL_SUCCESS_WITH_INFO) br = p_SQLBindParameter(p->stmt, 9, SQL_PARAM_INPUT, SQL_C_SLONG, SQL_INTEGER, 10, 0, &p->op_val, (SQLLEN)sizeof(int32_t), &p->ind_op);
        if (br != SQL_SUCCESS && br != SQL_SUCCESS_WITH_INFO) {
            append_diag(SQL_HANDLE_STMT, p->stmt, err_buf, err_cap, err_len);
            p_SQLFreeHandle(SQL_HANDLE_STMT, p->stmt);
            free(p->ci);
            free(p);
            return -1;
        }
        // Insert at bucket head so prev is NULL for safe eviction on failure.
        p->next = c->prep_buckets[b];
        c->prep_buckets[b] = p;
        prev = NULL;
    }

    p->top_val = (int32_t)max_rows;
    memcpy(p->max_lsn, max_lsn_bin, 10);
    memcpy(p->from_lsn, from_lsn_bin, 10);
    memcpy(p->from_seq, from_seq_bin, 10);
    p->op_val = (int32_t)op;
    c->result_ready = 0;

    SQLRETURN er = p_SQLExecute(p->stmt);
    if (er != SQL_SUCCESS && er != SQL_SUCCESS_WITH_INFO) {
        append_diag(SQL_HANDLE_STMT, p->stmt, err_buf, err_cap, err_len);
        prep_unlink_and_free(c, b, prev, p);
        return -1;
    }
    int ret = collect_result_cdc1(c, p->stmt, &p->meta, max_rows, out, out_cap, out_len, err_buf, err_cap, err_len);
    if (ret < 0) {
        prep_unlink_and_free(c, b, prev, p);
        return ret;
    }
    // Close server cursor (fetch may have stopped early at max_rows) before next SQLExecute.
    p_SQLFreeStmt(p->stmt, SQL_CLOSE);
    return ret;
}

int blood_cdc_sqlserver_result(void *handle, unsigned char *out, size_t out_cap, size_t *out_len,
                               char *err_buf, size_t err_cap, size_t *err_len) {
    if (out_len) *out_len = 0;
    if (err_len) *err_len = 0;
    BcdcConn *c = (BcdcConn *)handle;
    if (!c || !c->result_ready) {
        write_err(err_buf, err_cap, err_len, "no pending ODBC result");
        return -1;
    }
    if (out_len) *out_len = c->result_len;
    if (!out || out_cap < c->result_len) return 1;
    if (c->result_len) memcpy(out, c->result, c->result_len);
    c->result_ready = 0;
    shrink_result(c);
    return 0;
}
