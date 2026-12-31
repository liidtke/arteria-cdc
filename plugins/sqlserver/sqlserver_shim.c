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
#define SQL_NTS (-3)
#define SQL_C_CHAR 1
#define SQL_C_WCHAR (-8)
#define SQL_C_BINARY (-2)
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
static SQLRETURN (*p_SQLGetDiagRec)(SQLSMALLINT, SQLHANDLE, SQLSMALLINT, SQLCHAR *, SQLINTEGER *, SQLCHAR *, SQLSMALLINT, SQLSMALLINT *) = NULL;
static SQLRETURN (*p_SQLExecDirect)(SQLHANDLE, SQLCHAR *, SQLINTEGER) = NULL;
static SQLRETURN (*p_SQLExecDirectW)(SQLHANDLE, uint16_t *, SQLINTEGER) = NULL;
static SQLRETURN (*p_SQLNumResultCols)(SQLHANDLE, SQLSMALLINT *) = NULL;
static SQLRETURN (*p_SQLDescribeCol)(SQLHANDLE, SQLUSMALLINT, SQLCHAR *, SQLSMALLINT, SQLSMALLINT *, SQLSMALLINT *, SQLULEN *, SQLSMALLINT *, SQLSMALLINT *) = NULL;
static SQLRETURN (*p_SQLFetch)(SQLHANDLE) = NULL;
static SQLRETURN (*p_SQLGetData)(SQLHANDLE, SQLUSMALLINT, SQLSMALLINT, void *, SQLLEN, SQLLEN *) = NULL;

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
    LOAD(p_SQLGetDiagRec, "SQLGetDiagRec");
    LOAD(p_SQLExecDirect, "SQLExecDirect");
    LOAD(p_SQLExecDirectW, "SQLExecDirectW");
    LOAD(p_SQLNumResultCols, "SQLNumResultCols");
    LOAD(p_SQLDescribeCol, "SQLDescribeCol");
    LOAD(p_SQLFetch, "SQLFetch");
    LOAD(p_SQLGetData, "SQLGetData");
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

typedef struct {
    SQLHANDLE env;
    SQLHANDLE dbc;
    // Reusable result buffer retained across queries so a result larger than the caller's first
    // buffer can be copied out without re-executing the SQL statement.
    unsigned char *result;
    size_t result_cap;
    size_t result_len;
    int result_ready;
} BcdcConn;

typedef struct {
    SQLHANDLE stmt;
} BcdcStmt;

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

static void *make_cstr(const uint8_t *bytes, size_t len) {
    char *out = (char *)malloc(len + 1);
    if (!out) return NULL;
    if (len) memcpy(out, bytes, len);
    out[len] = 0;
    return out;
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
    if (c->dbc) {
        if (p_SQLDisconnect) p_SQLDisconnect(c->dbc);
        if (p_SQLFreeHandle) p_SQLFreeHandle(SQL_HANDLE_DBC, c->dbc);
    }
    if (c->env && p_SQLFreeHandle) p_SQLFreeHandle(SQL_HANDLE_ENV, c->env);
    free(c->result);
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

// Decodes little-endian UTF-16 code units (unixODBC SQLWCHAR) into UTF-8.
static int append_utf16le_as_utf8(CellBuf *cb, const unsigned char *p, size_t bytes) {
    size_t units = bytes / 2;
    for (size_t i = 0; i < units; i++) {
        uint32_t u = (uint32_t)p[i * 2] | ((uint32_t)p[i * 2 + 1] << 8);
        if (u >= 0xD800 && u <= 0xDBFF && i + 1 < units) {
            uint32_t v = (uint32_t)p[(i + 1) * 2] | ((uint32_t)p[(i + 1) * 2 + 1] << 8);
            if (v >= 0xDC00 && v <= 0xDFFF) {
                uint32_t cp = 0x10000 + ((u - 0xD800) << 10) + (v - 0xDC00);
                if (!append_utf8(cb, cp)) return 0;
                i++;
                continue;
            }
        }
        if (u >= 0xD800 && u <= 0xDFFF) u = 0xFFFD;
        if (!append_utf8(cb, u)) return 0;
    }
    return 1;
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
    cb->len = 0;
    *is_null = 0;
    int first = 1;
    for (;;) {
        SQLLEN ind = 0;
        SQLRETURN r = p_SQLGetData(st->stmt, col, ctype, chunk, (SQLLEN)(binary ? sizeof(chunk) : sizeof(chunk) - 2), &ind);
        if (r == SQL_NO_DATA) {
            if (first) { *is_null = 1; }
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
            if (ind >= 0) {
                got = (size_t)ind;
                if (got > sizeof(chunk) - 2) got = sizeof(chunk) - 2;
            } else {
                size_t cap = sizeof(chunk) - 2;
                while (got + 1 < cap && (chunk[got] != 0 || chunk[got + 1] != 0)) got += 2;
            }
            got &= ~(size_t)1;
            if (!append_utf16le_as_utf8(cb, chunk, got)) return -2;
        }
        first = 0;
        if (r == SQL_SUCCESS) return 0;
        if (got == 0 && r == SQL_SUCCESS_WITH_INFO) return 0;
    }
}

int blood_cdc_sqlserver_query(void *handle, const uint8_t *sql, size_t sql_len, uint64_t max_rows,
                              unsigned char *out, size_t out_cap, size_t *out_len,
                              char *err_buf, size_t err_cap, size_t *err_len) {
    if (out_len) *out_len = 0;
    if (err_len) *err_len = 0;
    BcdcConn *c = (BcdcConn *)handle;
    if (!c || !p_SQLExecDirect) { write_err(err_buf, err_cap, err_len, "connection not open"); return -1; }
    c->result_ready = 0;
    BcdcStmt st;
    st.stmt = NULL;
    if (p_SQLAllocHandle(SQL_HANDLE_STMT, c->dbc, &st.stmt) != SQL_SUCCESS) {
        append_diag(SQL_HANDLE_DBC, c->dbc, err_buf, err_cap, err_len);
        return -1;
    }
    uint16_t *sql_w = make_wide(sql, sql_len, NULL);
    if (!sql_w) { write_err(err_buf, err_cap, err_len, "out of memory"); p_SQLFreeHandle(SQL_HANDLE_STMT, st.stmt); return -1; }
    SQLRETURN r = p_SQLExecDirectW(st.stmt, sql_w, SQL_NTS);
    free(sql_w);
    if (r != SQL_SUCCESS && r != SQL_SUCCESS_WITH_INFO && r != SQL_NO_DATA) {
        append_diag(SQL_HANDLE_STMT, st.stmt, err_buf, err_cap, err_len);
        p_SQLFreeHandle(SQL_HANDLE_STMT, st.stmt);
        return -1;
    }
    SQLSMALLINT ncols = 0;
    if (p_SQLNumResultCols(st.stmt, &ncols) != SQL_SUCCESS) {
        append_diag(SQL_HANDLE_STMT, st.stmt, err_buf, err_cap, err_len);
        p_SQLFreeHandle(SQL_HANDLE_STMT, st.stmt);
        return -1;
    }
    Writer w;
    w.buf = c->result; w.cap = c->result_cap; w.len = 0; w.oom = 0;
    w_bytes(&w, "CDC1", 4);
    w_u8(&w, 1); w_u8(&w, 0);
    w_u16(&w, (uint16_t)ncols);
    w_u32(&w, 0); // row count patched after rows

    char (*names)[256] = NULL;
    SQLSMALLINT *types = NULL;
    if (ncols > 0) {
        names = (char (*)[256])calloc((size_t)ncols, 256);
        types = (SQLSMALLINT *)calloc((size_t)ncols, sizeof(SQLSMALLINT));
        if (!names || !types) { free(names); free(types); write_err(err_buf, err_cap, err_len, "out of memory"); p_SQLFreeHandle(SQL_HANDLE_STMT, st.stmt); return -1; }
    }
    for (SQLSMALLINT i = 0; i < ncols; i++) {
        SQLCHAR name[256];
        SQLSMALLINT namelen = 0, dt = 0, dec = 0, nullable = 0;
        SQLULEN colsize = 0;
        memset(name, 0, sizeof(name));
        SQLRETURN dr = p_SQLDescribeCol(st.stmt, (SQLUSMALLINT)(i + 1), name, (SQLSMALLINT)(sizeof(name) - 1), &namelen, &dt, &colsize, &dec, &nullable);
        if (dr != SQL_SUCCESS && dr != SQL_SUCCESS_WITH_INFO) {
            append_diag(SQL_HANDLE_STMT, st.stmt, err_buf, err_cap, err_len);
            free(names); free(types); p_SQLFreeHandle(SQL_HANDLE_STMT, st.stmt);
            return -1;
        }
        if (namelen < 0) namelen = 0;
        if (namelen > (SQLSMALLINT)(sizeof(name) - 1)) namelen = (SQLSMALLINT)(sizeof(name) - 1);
        name[namelen] = 0;
        memcpy(names[i], name, (size_t)namelen + 1);
        types[i] = dt;
        w_u16(&w, (uint16_t)namelen);
        w_bytes(&w, name, (size_t)namelen);
        if (w.oom) break;
    }

    uint32_t row_count = 0;
    if (!w.oom && ncols >= 0) {
        uint64_t limit = max_rows == 0 ? 1000000u : max_rows;
        CellBuf cb = {NULL, 0, 0};
        for (;;) {
            if ((uint64_t)row_count >= limit) break;
            SQLRETURN fr = p_SQLFetch(st.stmt);
            if (fr == SQL_NO_DATA) break;
            if (fr != SQL_SUCCESS && fr != SQL_SUCCESS_WITH_INFO) {
                append_diag(SQL_HANDLE_STMT, st.stmt, err_buf, err_cap, err_len);
                free(cb.data); free(names); free(types); p_SQLFreeHandle(SQL_HANDLE_STMT, st.stmt);
                return -1;
            }
            for (SQLSMALLINT i = 0; i < ncols; i++) {
                int is_null = 0;
                int rc = fetch_cell(&st, (SQLUSMALLINT)(i + 1), types[i], &is_null, &cb, err_buf, err_cap, err_len);
                if (rc != 0) {
                    free(cb.data); free(names); free(types);
                    p_SQLFreeHandle(SQL_HANDLE_STMT, st.stmt);
                    if (rc == -2) write_err(err_buf, err_cap, err_len, "out of memory");
                    return -1;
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
        free(cb.data);
    }
    free(names);
    free(types);
    p_SQLFreeHandle(SQL_HANDLE_STMT, st.stmt);
    c->result = w.buf;
    c->result_cap = w.cap;
    if (w.oom) {
        c->result_ready = 0;
        write_err(err_buf, err_cap, err_len, "out of memory");
        return -1;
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
        if (w.len) memcpy(out, c->result, w.len);
        c->result_ready = 0;
        return 0;
    }
    c->result_ready = 1;
    return 1;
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
    return 0;
}
