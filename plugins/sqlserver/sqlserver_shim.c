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
static int odbc_tried = 0;
static SQLRETURN (*p_SQLAllocHandle)(SQLSMALLINT, SQLHANDLE, SQLHANDLE *) = NULL;
static SQLRETURN (*p_SQLFreeHandle)(SQLSMALLINT, SQLHANDLE) = NULL;
static SQLRETURN (*p_SQLSetEnvAttr)(SQLHANDLE, SQLINTEGER, void *, SQLINTEGER) = NULL;
static SQLRETURN (*p_SQLDriverConnect)(SQLHANDLE, void *, SQLCHAR *, SQLSMALLINT, SQLCHAR *, SQLSMALLINT, SQLSMALLINT *, SQLUSMALLINT) = NULL;
static SQLRETURN (*p_SQLDisconnect)(SQLHANDLE) = NULL;
static SQLRETURN (*p_SQLGetDiagRec)(SQLSMALLINT, SQLHANDLE, SQLSMALLINT, SQLCHAR *, SQLINTEGER *, SQLCHAR *, SQLSMALLINT, SQLSMALLINT *) = NULL;
static SQLRETURN (*p_SQLExecDirect)(SQLHANDLE, SQLCHAR *, SQLINTEGER) = NULL;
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

static int load_odbc(void) {
    if (odbc_tried) return odbc_lib != NULL;
    odbc_tried = 1;
    const char *names[] = {"libodbc.so.2", "libodbc.so.1", "libodbc.so", NULL};
    for (int i = 0; names[i]; i++) {
        odbc_lib = dlopen(names[i], RTLD_NOW | RTLD_LOCAL);
        if (odbc_lib) break;
    }
    if (!odbc_lib) return 0;
#define LOAD(fn, sym) do { *(void **)(&fn) = dlsym(odbc_lib, sym); if (!fn) return 0; } while (0)
    LOAD(p_SQLAllocHandle, "SQLAllocHandle");
    LOAD(p_SQLFreeHandle, "SQLFreeHandle");
    LOAD(p_SQLSetEnvAttr, "SQLSetEnvAttr");
    LOAD(p_SQLDriverConnect, "SQLDriverConnect");
    LOAD(p_SQLDisconnect, "SQLDisconnect");
    LOAD(p_SQLGetDiagRec, "SQLGetDiagRec");
    LOAD(p_SQLExecDirect, "SQLExecDirect");
    LOAD(p_SQLNumResultCols, "SQLNumResultCols");
    LOAD(p_SQLDescribeCol, "SQLDescribeCol");
    LOAD(p_SQLFetch, "SQLFetch");
    LOAD(p_SQLGetData, "SQLGetData");
#undef LOAD
    return 1;
}

typedef struct {
    SQLHANDLE env;
    SQLHANDLE dbc;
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
    int overflow;
} Writer;

static void w_reserve(Writer *w, size_t n) {
    if (w->overflow) { w->len += n; return; }
    if (n > w->cap || w->len > w->cap - n) { w->overflow = 1; w->len += n; return; }
}
static void w_u8(Writer *w, uint8_t v) {
    w_reserve(w, 1);
    if (!w->overflow) w->buf[w->len - 1] = v;
}
static void w_u16(Writer *w, uint16_t v) {
    w_reserve(w, 2);
    if (!w->overflow) { size_t at = w->len - 2; w->buf[at] = (unsigned char)(v >> 8); w->buf[at + 1] = (unsigned char)(v & 0xff); }
}
static void w_u32(Writer *w, uint32_t v) {
    w_reserve(w, 4);
    if (!w->overflow) { size_t at = w->len - 4; w->buf[at] = (unsigned char)(v >> 24); w->buf[at + 1] = (unsigned char)((v >> 16) & 0xff); w->buf[at + 2] = (unsigned char)((v >> 8) & 0xff); w->buf[at + 3] = (unsigned char)(v & 0xff); }
}
static void w_bytes(Writer *w, const void *p, size_t n) {
    w_reserve(w, n);
    if (!w->overflow) memcpy(w->buf + w->len - n, p, n);
}

static void *make_cstr(const uint8_t *bytes, size_t len) {
    char *out = (char *)malloc(len + 1);
    if (!out) return NULL;
    if (len) memcpy(out, bytes, len);
    out[len] = 0;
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
    char *conn_c = (char *)make_cstr(conn_str, conn_str_len);
    if (!conn_c) { write_err(err_buf, err_cap, err_len, "out of memory"); p_SQLFreeHandle(SQL_HANDLE_DBC, c->dbc); p_SQLFreeHandle(SQL_HANDLE_ENV, c->env); free(c); return NULL; }
    SQLCHAR outstr[1024];
    SQLSMALLINT outlen = 0;
    SQLRETURN r = p_SQLDriverConnect(c->dbc, NULL, (SQLCHAR *)conn_c, SQL_NTS, outstr, (SQLSMALLINT)sizeof(outstr), &outlen, SQL_DRIVER_NOPROMPT);
    free(conn_c);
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
    free(c);
}

typedef struct {
    unsigned char *data;
    size_t len;
    size_t cap;
} CellBuf;

static int cell_append(CellBuf *cb, const void *p, size_t n) {
    if (n == 0) return 1;
    if (cb->len + n > cb->cap) {
        size_t cap = cb->cap ? cb->cap * 2 : 256;
        while (cap < cb->len + n) cap *= 2;
        unsigned char *nbuf = (unsigned char *)realloc(cb->data, cap);
        if (!nbuf) return 0;
        cb->data = nbuf;
        cb->cap = cap;
    }
    memcpy(cb->data + cb->len, p, n);
    cb->len += n;
    return 1;
}

static int cell_append_hex(CellBuf *cb, const unsigned char *p, size_t n) {
    static const char hex[] = "0123456789abcdef";
    for (size_t i = 0; i < n; i++) {
        unsigned char pair[2];
        pair[0] = (unsigned char)hex[p[i] >> 4];
        pair[1] = (unsigned char)hex[p[i] & 15];
        if (!cell_append(cb, pair, 2)) return 0;
    }
    return 1;
}

static int is_binary_type(SQLSMALLINT t) { return t == SQL_BINARY || t == SQL_VARBINARY || t == SQL_LONGVARBINARY; }

// Fetches one cell as text or null. Returns 0 ok, -1 odbc error, -2 oom.
static int fetch_cell(BcdcStmt *st, SQLUSMALLINT col, SQLSMALLINT datatype, int *is_null, CellBuf *cb,
                      char *err_buf, size_t err_cap, size_t *err_len) {
    int binary = is_binary_type(datatype);
    SQLSMALLINT ctype = binary ? SQL_C_BINARY : SQL_C_CHAR;
    unsigned char chunk[4097];
    cb->len = 0;
    *is_null = 0;
    int first = 1;
    for (;;) {
        SQLLEN ind = 0;
        memset(chunk, 0, sizeof(chunk));
        SQLRETURN r = p_SQLGetData(st->stmt, col, ctype, chunk, (SQLLEN)(binary ? sizeof(chunk) : sizeof(chunk) - 1), &ind);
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
            if (ind >= 0 && (size_t)ind < sizeof(chunk)) got = (size_t)ind;
            else got = strnlen((char *)chunk, sizeof(chunk) - 1);
            if (!cell_append(cb, chunk, got)) return -2;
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
    BcdcStmt st;
    st.stmt = NULL;
    if (p_SQLAllocHandle(SQL_HANDLE_STMT, c->dbc, &st.stmt) != SQL_SUCCESS) {
        append_diag(SQL_HANDLE_DBC, c->dbc, err_buf, err_cap, err_len);
        return -1;
    }
    char *sql_c = (char *)make_cstr(sql, sql_len);
    if (!sql_c) { write_err(err_buf, err_cap, err_len, "out of memory"); p_SQLFreeHandle(SQL_HANDLE_STMT, st.stmt); return -1; }
    SQLRETURN r = p_SQLExecDirect(st.stmt, (SQLCHAR *)sql_c, SQL_NTS);
    free(sql_c);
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
    w.buf = out; w.cap = out_cap; w.len = 0; w.overflow = 0;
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
        if (w.overflow) { break; }
    }

    uint32_t row_count = 0;
    if (!w.overflow && ncols >= 0) {
        uint64_t limit = max_rows == 0 ? 1000000u : max_rows;
        for (;;) {
            if ((uint64_t)row_count >= limit) break;
            SQLRETURN fr = p_SQLFetch(st.stmt);
            if (fr == SQL_NO_DATA) break;
            if (fr != SQL_SUCCESS && fr != SQL_SUCCESS_WITH_INFO) {
                append_diag(SQL_HANDLE_STMT, st.stmt, err_buf, err_cap, err_len);
                free(names); free(types); p_SQLFreeHandle(SQL_HANDLE_STMT, st.stmt);
                return -1;
            }
            CellBuf cb = {NULL, 0, 0};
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
                if (w.overflow) break;
            }
            free(cb.data);
            if (w.overflow) break;
            row_count++;
        }
    }
    free(names);
    free(types);
    p_SQLFreeHandle(SQL_HANDLE_STMT, st.stmt);
    if (out_len) *out_len = w.len;
    if (w.overflow) return 1; // caller retries with a larger buffer
    if (w.cap >= 12) {
        w.buf[8] = (unsigned char)(row_count >> 24);
        w.buf[9] = (unsigned char)((row_count >> 16) & 0xff);
        w.buf[10] = (unsigned char)((row_count >> 8) & 0xff);
        w.buf[11] = (unsigned char)(row_count & 0xff);
    }
    return 0;
}
