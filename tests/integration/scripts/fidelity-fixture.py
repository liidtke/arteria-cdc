#!/usr/bin/env python3
"""Generate deterministic rich CDC fixture data and expected canonical records.

The generated SQL/Mongo scripts exercise values, NULL transitions, Unicode, binary data and
all three payload tiers (inline, single ref, chunked ref) through the real source plugins,
engine, Arteria broker and C# hydration client. `expected.json` is compared field-for-field
by the live .NET fidelity test after the records have been hydrated in the client.
"""
import argparse
import base64
import hashlib
import json
import math
import random
import sys
import uuid
from decimal import Decimal


def sha(seed: str, label: str, n: int = 32) -> bytes:
    return hashlib.shake_256(f"{seed}:{label}".encode()).digest(n)


def rand_bytes(seed: str, label: str, n: int) -> bytes:
    return hashlib.shake_256(f"{seed}:{label}".encode()).digest(n)


def percent_encode(s: str) -> str:
    out = []
    for b in s.encode("utf-8"):
        c = chr(b)
        if ("A" <= c <= "Z") or ("a" <= c <= "z") or ("0" <= c <= "9") or c in "-_.~":
            out.append(c)
        else:
            out.append(f"%{b:02X}")
    return "".join(out)


def mongo_key(db: str, coll: str, value_type: str, value) -> str:
    if value_type == "oid":
        tag = f"oid:{value}"
    elif value_type == "uuid":
        tag = f"uu:{percent_encode(str(value).lower())}"
    elif value_type == "int":
        tag = f"i:{value}"
    elif value_type == "text":
        tag = f"s:{percent_encode(value)}"
    else:
        raise ValueError(value_type)
    return f"{db}.{coll}|_id={tag}"


def val(kind: str, value=None):
    if kind == "Null":
        return "Null"
    if kind == "ToastUnchanged":
        return "ToastUnchanged"
    if kind == "Bool":
        return {"Bool": {"0": bool(value)}}
    if kind == "Int":
        return {"Int": {"0": int(value)}}
    if kind == "UInt":
        return {"UInt": {"0": int(value)}}
    if kind in ("Decimal", "Timestamp", "Uuid", "ObjectId", "Bytes", "Text", "Document"):
        return {kind: {"0": str(value)}}
    raise ValueError(kind)


SQL_COLUMNS = [
    ("id", "int"),
    ("status", "nvarchar"),
    ("amount", "decimal"),
    ("updated_at", "datetime2"),
    ("tenant_code", "nvarchar"),
    ("external_uid", "uniqueidentifier"),
    ("is_active", "bit"),
    ("item_count", "int"),
    ("total_amount", "decimal"),
    ("created_offset", "datetimeoffset"),
    ("checksum_bin", "varbinary"),
    ("customer_name", "nvarchar"),
    ("metadata_json", "nvarchar"),
    ("attachment_bin", "varbinary"),
]

SQL_SCHEMA = [
    {
        "name": name,
        "type_name": type_name,
        "nullable": True,
        "primary_key": name == "id",
        "ordinal": i,
    }
    for i, (name, type_name) in enumerate(SQL_COLUMNS)
]


def fmt_dec(value, scale: int) -> str:
    return f"{Decimal(str(value)).quantize(Decimal(1).scaleb(-scale)):f}"


def sql_row_values(row: dict) -> list:
    values = []
    for name, type_name in SQL_COLUMNS:
        raw = row.get(name)
        if raw is None:
            values.append(val("Null"))
        elif name == "id":
            values.append(val("Int", raw))
        elif type_name == "int":
            values.append(val("Int", raw))
        elif type_name == "bit":
            values.append(val("Bool", raw))
        elif type_name in ("nvarchar", "char"):
            values.append(val("Text", raw))
        elif type_name in ("decimal", "money", "smallmoney"):
            scale = 4 if name == "amount" else 6
            values.append(val("Decimal", fmt_dec(raw, scale)))
        elif type_name in ("datetime2", "datetimeoffset", "datetime"):
            values.append(val("Timestamp", raw))
        elif type_name == "uniqueidentifier":
            values.append(val("Uuid", raw.upper()))
        elif type_name in ("varbinary", "binary"):
            values.append(val("Bytes", raw.hex()))
        else:
            values.append(val("Text", raw))
    return values


def sql_quote_str(s: str) -> str:
    return "N'" + s.replace("'", "''") + "'"


def sql_string_expr(s: str, var: str) -> str:
    """Build an NVARCHAR(MAX) expression without a single huge T-SQL literal."""
    if len(s) <= 4000:
        return sql_quote_str(s)
    chunks = [s[i:i + 2000] for i in range(0, len(s), 2000)]
    expr = " + ".join(f"CAST({sql_quote_str(c)} AS NVARCHAR(MAX))" for c in chunks)
    return f"@str_{var}"


def sql_binary_expr(data: bytes, var: str) -> str:
    if len(data) <= 4000:
        return "0x" + data.hex()
    chunks = [data[i:i + 2000] for i in range(0, len(data), 2000)]
    expr = " + ".join(f"CAST(0x{c.hex()} AS VARBINARY(MAX))" for c in chunks)
    return f"@bin_{var}"


def emit_sql_value(column: str, type_name: str, raw, var_id: str, decls: list) -> str:
    if raw is None:
        return "NULL"
    if column == "id" or type_name == "int":
        return str(raw)
    if type_name == "bit":
        return "1" if raw else "0"
    if type_name == "decimal":
        return fmt_dec(raw, 4 if column == "amount" else 6)
    if type_name in ("nvarchar", "char"):
        if len(raw) > 4000:
            var = f"{var_id}_{column}"
            chunks = [raw[i:i + 2000] for i in range(0, len(raw), 2000)]
            decls.append(f"DECLARE @str_{var} NVARCHAR(MAX);")
            decls.append(f"SET @str_{var} = CAST({sql_quote_str(chunks[0])} AS NVARCHAR(MAX));")
            for c in chunks[1:]:
                decls.append(f"SET @str_{var} = @str_{var} + CAST({sql_quote_str(c)} AS NVARCHAR(MAX));")
            return f"@str_{var}"
        return sql_quote_str(raw)
    if type_name in ("datetime2", "datetimeoffset", "datetime"):
        return sql_quote_str(raw)
    if type_name == "uniqueidentifier":
        return sql_quote_str(raw)
    if type_name in ("varbinary", "binary"):
        if len(raw) > 2000:
            var = f"{var_id}_{column}"
            chunks = [raw[i:i + 1000] for i in range(0, len(raw), 1000)]
            decls.append(f"DECLARE @bin_{var} VARBINARY(MAX);")
            decls.append(f"SET @bin_{var} = CAST(0x{chunks[0].hex()} AS VARBINARY(MAX));")
            for c in chunks[1:]:
                decls.append(f"SET @bin_{var} = @bin_{var} + CAST(0x{c.hex()} AS VARBINARY(MAX));")
            return f"@bin_{var}"
        return "0x" + raw.hex()
    return sql_quote_str(str(raw))


def emit_sql_insert(row: dict, var_id: str) -> list[str]:
    decls = []
    cols = []
    exprs = []
    for name, type_name in SQL_COLUMNS:
        raw = row.get(name)
        cols.append(name)
        exprs.append(emit_sql_value(name, type_name, raw, var_id, decls))
    stmt = (
        f"INSERT INTO dbo.Orders ({', '.join(cols)}) VALUES ({', '.join(exprs)});"
    )
    return decls + [stmt, "GO"]


def emit_sql_update(row: dict, var_id: str) -> list[str]:
    decls = []
    sets = []
    for name, type_name in SQL_COLUMNS:
        if name == "id":
            continue
        raw = row.get(name)
        sets.append(f"{name} = {emit_sql_value(name, type_name, raw, var_id, decls)}")
    stmt = f"UPDATE dbo.Orders SET {', '.join(sets)} WHERE id = {row['id']};"
    return decls + [stmt, "GO"]


MONGO_SCHEMA = [
    {"name": "_id", "type_name": "bson", "nullable": False, "primary_key": True, "ordinal": 0},
    {"name": "document", "type_name": "bson_document", "nullable": True, "primary_key": False, "ordinal": 1},
]


def mongo_val_from_ejson(obj: dict):
    """Maps a canonical EJSON id/top-level scalar to the CDC model Value."""
    if isinstance(obj, str):
        return val("Text", obj)
    if isinstance(obj, bool):
        return val("Bool", obj)
    if isinstance(obj, int):
        return val("Int", obj)
    if isinstance(obj, dict):
        if "$oid" in obj:
            return val("ObjectId", obj["$oid"])
        if "$numberLong" in obj:
            return val("Int", int(obj["$numberLong"]))
        if "$binary" in obj:
            b = base64.b64decode(obj["$binary"]["base64"])
            if obj["$binary"].get("subType") == "04" and len(b) == 16:
                return val("Uuid", str(uuid.UUID(bytes=b)))
            return val("Bytes", b.hex())
        if "$numberDecimal" in obj:
            return val("Decimal", obj["$numberDecimal"])
        if "$date" in obj:
            d = obj["$date"]
            if isinstance(d, dict):
                d = d["$numberLong"]
            return val("Timestamp", json.dumps(obj["$date"], separators=(",", ":")))
    raise ValueError(f"unsupported mongo id/value: {obj!r}")


def canon_json(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), sort_keys=False)


def mongo_doc_value(doc: dict) -> dict:
    return val("Document", canon_json(doc))


def record_doc(record: dict) -> str:
    return canon_json(record)


def make_sql_event(source: str, op: str, key: str, before: dict | None, after: dict | None) -> dict:
    return {
        "source": source,
        "table": "dbo.Orders",
        "op": op,
        "key": key,
        "position": {"kind": "sql_server", "lsn": "00000000000000000001", "seqval": "00000000000000000001"},
        "schema": SQL_SCHEMA,
        "before": None if before is None else sql_row_values(before),
        "after": None if after is None else sql_row_values(after),
        "ts_ms": 0,
    }


def make_mongo_event(source: str, op: str, key: str, before: dict | None, after: dict | None, id_value: dict) -> dict:
    schema = MONGO_SCHEMA
    b = None if before is None else [id_value, mongo_doc_value(before)]
    a = None if after is None else [id_value, mongo_doc_value(after)]
    return {
        "source": source,
        "table": "orders",
        "op": op,
        "key": key,
        "position": {"kind": "mongo_db", "resume_token": "{}", "operation_time_ms": 0},
        "schema": schema,
        "before": b,
        "after": a,
        "ts_ms": 0,
    }


def js_str(s: str) -> str:
    return json.dumps(s, ensure_ascii=False)


def emit_js_chunks(var: str, text: str, chunk_size: int = 16000) -> list[str]:
    lines = []
    first = True
    for i in range(0, len(text), chunk_size):
        piece = text[i:i + chunk_size]
        if first:
            lines.append(f"const {var} = {js_str(piece)};")
            first = False
        else:
            lines.append(f"{var} += {js_str(piece)};")
    if first:
        lines.append(f"const {var} = \"\";")
    return lines


def build_big_mongo_doc(seed: str) -> dict:
    return {
        "_id": {"$oid": (sha(seed, "mongoid")[:12]).hex()},
        "tenant": "tenant-alpha",
        "orderNo": {"$numberLong": str(9007199254740993 + int.from_bytes(sha(seed, "orderNo", 2), "big"))},
        "amount": {"$numberDecimal": "48291.005000"},
        "active": True,
        "createdAt": {"$date": {"$numberLong": "1770000000123"}},
        "traceId": {"$binary": {"base64": base64.b64encode(sha(seed, "trace", 16)).decode(), "subType": "04"}},
        "rawDigest": {"$binary": {"base64": base64.b64encode(sha(seed, "digest", 8)).decode(), "subType": "00"}},
        "tags": ["priority", "br-sp", "quote\"here", "são"],
        "customer": {"name": "Maria José", "address": {"city": "São Paulo", "zip": "01310-100"}},
        "items": [
            {"sku": "SKU-001", "qty": 3, "unitPrice": {"$numberDecimal": "19.90"}},
            {"sku": "SKU-002", "qty": 1, "unitPrice": {"$numberDecimal": "0.01"}},
        ],
        "nullable": None,
    }


def write_fixture(seed: str, sql_id_base: int, live_sql_source: str, live_mongo_source: str,
                  sql_snap_source: str, mongo_snap_source: str, sql_out: str, mongo_out: str,
                  expected_out: str, meta_out: str) -> None:
    rng = random.Random(int.from_bytes(sha(seed, "rng", 8), "big"))

    # ---------------- SQL Server fixture ----------------
    large_m = json.dumps({"blob": base64.b64encode(rand_bytes(seed, "sql-m", 135000)).decode()},
                         separators=(",", ":"))
    large_l = rand_bytes(seed, "sql-l", 700000)
    update_m = json.dumps({"updated": "blob", "blob": base64.b64encode(rand_bytes(seed, "sql-upd", 90000)).decode()},
                          separators=(",", ":"))

    sql_rows = {}
    row0 = {
        "id": sql_id_base,
        "status": "São Paulo & 100% 'quoted' \"x\" \\ back\nline",
        "amount": "12345.6789",
        "updated_at": "2026-02-03 04:05:06.1234567",
        "tenant_code": "acme & co=100% / são paulo",
        "external_uid": "0f8fad5b-d9cb-469f-a165-70867728950e",
        "is_active": True,
        "item_count": None,
        "total_amount": "-999999999999.999999",
        "created_offset": "2026-02-03 04:05:06.1234567 +05:30",
        "checksum_bin": bytes.fromhex("000affdeadbeef"),
        "customer_name": "Maria José — 東京 😀 & <tag> \"quotes\"",
        "metadata_json": '{"k":"v","nested":[1,true,null,"xn--"]}',
        "attachment_bin": None,
    }
    row1 = {
        "id": sql_id_base + 1,
        "status": "tier-m-ref",
        "amount": "0.0001",
        "updated_at": "2026-03-04 05:06:07.0000001",
        "tenant_code": None,
        "external_uid": None,
        "is_active": False,
        "item_count": 42,
        "total_amount": "48291.005000",
        "created_offset": "2026-03-04 05:06:07.0000001 +00:00",
        "checksum_bin": bytes.fromhex("dead"),
        "customer_name": "Tier M ref",
        "metadata_json": large_m,
        "attachment_bin": None,
    }
    row1_after = dict(row1)
    row1_after.update({
        "status": "tier-m-shrunk",
        "customer_name": "Tier M shrunk",
        "metadata_json": '{"shrunk":true}',
    })
    row2 = {
        "id": sql_id_base + 2,
        "status": "tier-l-chunked",
        "amount": "-123456789.1234",
        "updated_at": "2026-04-05 06:07:08.1234567",
        "tenant_code": "tenant-l",
        "external_uid": "ffffffff-ffff-ffff-ffff-ffffffffffff",
        "is_active": True,
        "item_count": 0,
        "total_amount": "0.000001",
        "created_offset": "2026-04-05 06:07:08.1234567 -07:00",
        "checksum_bin": bytes(range(16)),
        "customer_name": "Tier L chunked",
        "metadata_json": '{"kind":"large-binary"}',
        "attachment_bin": large_l,
    }
    row3 = {
        "id": sql_id_base + 3,
        "status": "nulls",
        "amount": "0.0000",
        "updated_at": "2026-05-06 07:08:09.0000000",
        "tenant_code": None,
        "external_uid": None,
        "is_active": None,
        "item_count": None,
        "total_amount": None,
        "created_offset": None,
        "checksum_bin": None,
        "customer_name": None,
        "metadata_json": None,
        "attachment_bin": None,
    }
    row4 = {
        "id": sql_id_base + 4,
        "status": "before-update",
        "amount": "10.0000",
        "updated_at": "2026-06-07 08:09:10.0000000",
        "tenant_code": None,
        "external_uid": None,
        "is_active": True,
        "item_count": 5,
        "total_amount": "20.000000",
        "created_offset": None,
        "checksum_bin": None,
        "customer_name": "initial",
        "metadata_json": '{"state":"before"}',
        "attachment_bin": None,
    }
    row4_after = {
        "id": sql_id_base + 4,
        "status": "after-update-✓",
        "amount": "99.9900",
        "updated_at": "2026-06-08 09:10:11.1234567",
        "tenant_code": "tenant-updated & 100%",
        "external_uid": "123e4567-e89b-12d3-a456-426614174000",
        "is_active": False,
        "item_count": None,
        "total_amount": "-0.000001",
        "created_offset": "2026-06-08 09:10:11.1234567 +02:00",
        "checksum_bin": bytes.fromhex("00ff10"),
        "customer_name": "changed \"name\"",
        "metadata_json": update_m,
        "attachment_bin": None,
    }
    row5 = {
        "id": sql_id_base + 5,
        "status": "to-delete",
        "amount": "7.5000",
        "updated_at": "2026-07-08 09:10:11.0000000",
        "tenant_code": "delete-ten",
        "external_uid": "00000000-0000-0000-0000-000000000001",
        "is_active": False,
        "item_count": -1,
        "total_amount": "123.456789",
        "created_offset": "2026-07-08 09:10:11.0000000 +00:00",
        "checksum_bin": bytes.fromhex("beef"),
        "customer_name": "delete me",
        "metadata_json": '{"delete":true}',
        "attachment_bin": None,
    }

    sql_lines = ["SET NOCOUNT ON;", "GO"]
    sql_expected = []

    def sql_key(row):
        return f"id=i:{row['id']}"

    ops = [
        ("insert", "r0", row0, None),
        ("insert", "r1", row1, None),
        ("update", "r1u", row1_after, row1),
        ("insert", "r2", row2, None),
        ("insert", "r3", row3, None),
        ("insert", "r4", row4, None),
        ("update", "r4u", row4_after, row4),
        ("insert", "r5", row5, None),
        ("delete", "r5d", None, row5),
    ]
    for kind, var_id, new_row, old_row in ops:
        if kind == "insert":
            sql_lines.extend(emit_sql_insert(new_row, var_id))
            sql_expected.append(make_sql_event(live_sql_source, "c", sql_key(new_row), None, new_row))
        elif kind == "update":
            sql_lines.extend(emit_sql_update(new_row, var_id))
            sql_expected.append(make_sql_event(live_sql_source, "u", sql_key(new_row), old_row, new_row))
        else:
            sql_lines.extend([f"DELETE FROM dbo.Orders WHERE id = {old_row['id']};", "GO"])
            sql_expected.append(make_sql_event(live_sql_source, "d", sql_key(old_row), old_row, None))

    sql_final_rows = [row0, row1_after, row2, row3, row4_after]
    sql_snapshot_expected = [
        make_sql_event(sql_snap_source, "r", sql_key(row), None, row)
        for row in sql_final_rows
    ]
    with open(sql_out, "w", encoding="utf-8") as f:
        f.write("\n".join(sql_lines) + "\n")

    # ---------------- MongoDB fixture ----------------
    oid0 = (sha(seed, "mongo-oid0", 12)).hex()
    uuid1_bytes = sha(seed, "mongo-uuid1", 16)
    uuid1 = str(uuid.UUID(bytes=uuid1_bytes))
    str_id2 = f"fid/{seed[:8]} & k=v%20 são"
    int_id3 = 9007199254740993 + int.from_bytes(sha(seed, "mongo-int", 3), "big")
    oid4 = (sha(seed, "mongo-oid4", 12)).hex()

    doc0 = {
        "_id": {"$oid": oid0},
        "status": "open",
        "amount": {"$numberDecimal": "12.3400"},
        "active": True,
        "nullable": None,
        "tags": ["a", "b"],
        "customer": {"name": "Maria José", "address": {"city": "São Paulo", "zip": "01310-100"}},
        "blobPayload": "small-tier-s",
    }
    doc0_after = {
        "_id": {"$oid": oid0},
        "status": "paid-updated",
        "amount": {"$numberDecimal": "12.3400"},
        "active": False,
        "itemCount": {"$numberLong": "5"},
        "tags": ["a", "b"],
        "customer": {"name": "Maria José", "address": {"city": "São Paulo", "zip": "01310-100"}},
        "blobPayload": "small-tier-s",
    }
    # Keep only the fields the update touched for the JS $set/$unset.
    doc0_set = {
        "status": "paid-updated",
        "active": False,
        "itemCount": {"$numberLong": "5"},
    }

    doc1 = build_big_mongo_doc(seed)
    doc1["_id"] = {"$binary": {"base64": base64.b64encode(uuid1_bytes).decode(), "subType": "04"}}
    doc1["blobPayload"] = base64.b64encode(rand_bytes(seed, "mongo-m", 135000)).decode()

    doc2 = {
        "_id": str_id2,
        "status": "tier-l-chunked",
        "amount": {"$numberDecimal": "999999999999.999999"},
        "active": True,
        "createdAt": {"$date": {"$numberLong": "1770000000456"}},
        "traceId": {"$binary": {"base64": base64.b64encode(sha(seed, "trace2", 16)).decode(), "subType": "04"}},
        "rawDigest": {"$binary": {"base64": base64.b64encode(sha(seed, "digest2", 16)).decode(), "subType": "00"}},
        "tags": ["priority", "quote\"here", "são"],
        "customer": {"name": "Maria José", "address": {"city": "São Paulo", "zip": "01310-100"}},
        "items": [{"sku": "SKU-L", "qty": 7, "unitPrice": {"$numberDecimal": "1234.5600"}}],
        "nullable": None,
        "blobPayload": base64.b64encode(rand_bytes(seed, "mongo-l", 700000)).decode(),
    }

    doc3 = {
        "_id": {"$numberLong": str(int_id3)},
        "status": "delete-me",
        "amount": {"$numberDecimal": "1.20"},
        "createdAt": {"$date": {"$numberLong": "1770000000789"}},
        "blobPayload": "small-delete",
    }

    doc4 = {
        "_id": {"$oid": oid4},
        "status": "before-replace",
        "amount": {"$numberDecimal": "10.00"},
        "active": True,
        "nested": {"a": 1, "b": [True, None, "x"]},
    }
    doc4_after = {
        "_id": {"$oid": oid4},
        "status": "after-replace",
        "amount": {"$numberDecimal": "99.9900"},
        "active": False,
        "nested": {"a": 2, "c": {"deep": "✓"}},
        "added": "new-field",
        "nullable": None,
    }

    # Map an id EJSON fragment to its model Value for expected records.
    id0_val = mongo_val_from_ejson(doc0["_id"])
    id1_val = mongo_val_from_ejson(doc1["_id"])
    id2_val = mongo_val_from_ejson(doc2["_id"])
    id3_val = mongo_val_from_ejson(doc3["_id"])
    id4_val = mongo_val_from_ejson(doc4["_id"])

    keys = {
        0: mongo_key("cdc_test", "orders", "oid", oid0),
        1: mongo_key("cdc_test", "orders", "uuid", uuid1),
        2: mongo_key("cdc_test", "orders", "text", str_id2),
        3: mongo_key("cdc_test", "orders", "int", int_id3),
        4: mongo_key("cdc_test", "orders", "oid", oid4),
    }
    id_vals = {0: id0_val, 1: id1_val, 2: id2_val, 3: id3_val, 4: id4_val}

    mongo_expected = []
    mongo_lines = [
        "const cdcOrders = db.getSiblingDB('cdc_test').orders;",
        "function insertDoc(doc) { cdcOrders.insertOne(doc); return doc; }",
    ]

    def add_mongo_event(op, idx, before, after):
        mongo_expected.append(make_mongo_event(
            live_mongo_source, op, keys[idx], before, after, id_vals[idx]))

    # mongosh's EJSON.parse defaults to relaxed mode, which turns $numberLong into a JS
    # double; pass relaxed:false so the inserted BSON values match the expected fixture.
    def ejson_parse(text: str) -> str:
        return "EJSON.parse(" + js_str(text) + ", {relaxed: false})"

    # doc0 insert + update
    mongo_lines.append("const doc0 = insertDoc(" + ejson_parse(canon_json(doc0)) + ");")
    add_mongo_event("c", 0, None, doc0)
    mongo_lines.append("const set0 = " + ejson_parse(canon_json(doc0_set)) + ";")
    mongo_lines.append("cdcOrders.updateOne({_id: doc0._id}, {$set: set0, $unset: {nullable: ''}});")
    add_mongo_event("u", 0, doc0, doc0_after)

    # doc1 insert Tier M ref
    mongo_lines.extend(emit_js_chunks("blob1", doc1["blobPayload"]))
    doc1_base = {k: v for k, v in doc1.items() if k != "blobPayload"}
    mongo_lines.append("const doc1 = " + ejson_parse(canon_json(doc1_base)) + ";")
    mongo_lines.append("doc1.blobPayload = blob1;")
    mongo_lines.append("insertDoc(doc1);")
    add_mongo_event("c", 1, None, doc1)

    # doc2 insert Tier L chunked
    mongo_lines.extend(emit_js_chunks("blob2", doc2["blobPayload"]))
    doc2_base = {k: v for k, v in doc2.items() if k != "blobPayload"}
    mongo_lines.append("const doc2 = " + ejson_parse(canon_json(doc2_base)) + ";")
    mongo_lines.append("doc2.blobPayload = blob2;")
    mongo_lines.append("insertDoc(doc2);")
    add_mongo_event("c", 2, None, doc2)

    # doc3 insert + delete (pre-image should be present)
    mongo_lines.append("const doc3 = insertDoc(" + ejson_parse(canon_json(doc3)) + ");")
    add_mongo_event("c", 3, None, doc3)
    mongo_lines.append("cdcOrders.deleteOne({_id: doc3._id});")
    add_mongo_event("d", 3, doc3, None)

    # doc4 insert + replace
    mongo_lines.append("const doc4 = insertDoc(" + ejson_parse(canon_json(doc4)) + ");")
    add_mongo_event("c", 4, None, doc4)
    mongo_lines.append("const replacement4 = " + ejson_parse(canon_json(doc4_after)) + ";")
    mongo_lines.append("cdcOrders.replaceOne({_id: doc4._id}, replacement4);")
    add_mongo_event("u", 4, doc4, doc4_after)

    with open(mongo_out, "w", encoding="utf-8") as f:
        f.write("\n".join(mongo_lines) + "\n")

    mongo_snapshot_expected = [
        make_mongo_event(mongo_snap_source, "r", keys[i], None, doc, id_vals[i])
        for i, doc in ((0, doc0_after), (1, doc1), (2, doc2), (4, doc4_after))
    ]

    expected = {
        "topics": [
            f"cdc.{live_sql_source}.dbo.Orders",
            f"cdc.{live_mongo_source}.orders",
            f"cdc.{sql_snap_source}.dbo.Orders",
            f"cdc.{mongo_snap_source}.orders",
        ],
        "events": [
            {"record": r} for r in (sql_expected + mongo_expected + sql_snapshot_expected + mongo_snapshot_expected)
        ],
    }
    with open(expected_out, "w", encoding="utf-8") as f:
        json.dump(expected, f, ensure_ascii=False, separators=(",", ":"))

    meta = {
        "seed": seed,
        "sqlIdBase": sql_id_base,
        "sqlLiveSource": live_sql_source,
        "mongoLiveSource": live_mongo_source,
        "sqlSnapSource": sql_snap_source,
        "mongoSnapSource": mongo_snap_source,
        "sqlLiveEvents": len(sql_expected),
        "mongoLiveEvents": len(mongo_expected),
        "sqlSnapshotEvents": len(sql_snapshot_expected),
        "mongoSnapshotEvents": len(mongo_snapshot_expected),
        "topics": expected["topics"],
    }
    with open(meta_out, "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)
    print(f"fidelity fixture seed={seed} sql_id_base={sql_id_base} "
          f"events={len(expected['events'])}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", required=True)
    ap.add_argument("--sql-id-base", type=int, required=True)
    ap.add_argument("--live-sql-source", default="siscred")
    ap.add_argument("--live-mongo-source", default="mongo-it")
    ap.add_argument("--sql-snap-source", required=True)
    ap.add_argument("--mongo-snap-source", required=True)
    ap.add_argument("--sql-out", required=True)
    ap.add_argument("--mongo-out", required=True)
    ap.add_argument("--expected-out", required=True)
    ap.add_argument("--meta-out", required=True)
    args = ap.parse_args()
    write_fixture(
        args.seed,
        args.sql_id_base,
        args.live_sql_source,
        args.live_mongo_source,
        args.sql_snap_source,
        args.mongo_snap_source,
        args.sql_out,
        args.mongo_out,
        args.expected_out,
        args.meta_out,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
