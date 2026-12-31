#!/usr/bin/env python3
"""Generate deterministic mixed-tier SQL Server/MongoDB workloads for run-bench.sh.

The payloads are seeded high-entropy hex strings so zstd does not collapse them:
  Tier S: 1024 hex chars  -> ~1 KiB uncompressed, ~0.5 KiB compressed (inline)
  Tier M: 196608 hex chars -> ~192 KiB uncompressed, ~110 KiB compressed (offloaded ref)
  Tier L: 1048576 hex chars -> ~1 MiB uncompressed, ~530 KiB compressed (3 chunked refs)

Event tier selection is deterministic: x = (event_index * 37) % 100.
  B1: S x < 85, M 85 <= x < 97, L x >= 97 (85/12/3)
  B3: S x < 80, M 80 <= x < 95, L x >= 95 (80/15/5)
"""
import argparse
import hashlib
import json
import sys

TIER_BYTES = {"s": 512, "m": 98304, "l": 524288}
TIER_CHARS = {k: v * 2 for k, v in TIER_BYTES.items()}
THRESHOLDS = {"b1": (85, 97), "b3": (80, 95)}
DEFAULT_SEED = "arteria-cdc-bench"


def payload_hex(tier: str, seed: str) -> str:
    data = hashlib.shake_256(f"{seed}:{tier}".encode()).digest(TIER_BYTES[tier])
    return data.hex()


def tier_for(index: int, mode: str) -> str:
    first, second = THRESHOLDS[mode]
    x = (index * 37) % 100
    if x < first:
        return "s"
    if x < second:
        return "m"
    return "l"


def tier_counts(mode: str, count: int) -> dict:
    counts = {"s": 0, "m": 0, "l": 0}
    for i in range(count):
        counts[tier_for(i, mode)] += 1
    return counts


def wait_delay(ms: int) -> str:
    ms = max(1, int(ms))
    seconds, millis = divmod(ms, 1000)
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}.{millis:03d}"


def sql_payload_decls(payloads: dict) -> str:
    out = []
    for var, tier in (("pS", "s"), ("pM", "m"), ("pL", "l")):
        text = payloads[tier]
        chunks = [text[i:i + 2000] for i in range(0, len(text), 2000)]
        if len(chunks) == 1:
            out.append(f"DECLARE @{var} NVARCHAR(MAX) = N'{text}';")
        else:
            joined = " +\n  ".join(f"CAST(N'{chunk}' AS NVARCHAR(MAX))" for chunk in chunks)
            out.append(f"DECLARE @{var} NVARCHAR(MAX) =\n  {joined};")
    return "\n".join(out)


def js_payload_decls(payloads: dict) -> str:
    out = []
    for var, tier in (("pS", "s"), ("pM", "m"), ("pL", "l")):
        text = payloads[tier]
        chunks = [text[i:i + 2000] for i in range(0, len(text), 2000)]
        if len(chunks) == 1:
            out.append(f"const {var} = '{text}';")
        else:
            joined = " +\n  ".join(f"'{chunk}'" for chunk in chunks)
            out.append(f"const {var} =\n  {joined};")
    return "\n".join(out)


def sql_workload(args, payloads: dict) -> str:
    first, second = THRESHOLDS[args.mode]
    delay = wait_delay(args.tick_ms)
    paced = args.mode == "b1" and args.tick_ms > 0
    pause = f"  IF @done < @total WAITFOR DELAY '{delay}';\n" if paced else ""
    return f"""SET NOCOUNT ON;
DECLARE @next INT = (SELECT ISNULL(MAX(id), 0) + 1 FROM dbo.Orders);
DECLARE @total INT = {args.count};
DECLARE @batch INT = {args.batch};
DECLARE @done INT = 0;
DECLARE @n INT = 0;
{sql_payload_decls(payloads)}
WHILE @done < @total
BEGIN
  SET @n = CASE WHEN @total - @done > @batch THEN @batch ELSE @total - @done END;
  ;WITH n AS (
    SELECT TOP (@n) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS i
    FROM sys.all_objects a CROSS JOIN sys.all_objects b
  )
  INSERT INTO dbo.Orders (id, status, amount, updated_at, metadata_json)
  SELECT @next + @done + i,
    CASE
      WHEN ((@done + i) * 37) % 100 < {first} THEN N'bench-mix-s'
      WHEN ((@done + i) * 37) % 100 < {second} THEN N'bench-mix-m'
      ELSE N'bench-mix-l'
    END,
    CAST(42.5000 AS DECIMAL(18,4)),
    SYSUTCDATETIME(),
    CASE
      WHEN ((@done + i) * 37) % 100 < {first} THEN @pS
      WHEN ((@done + i) * 37) % 100 < {second} THEN @pM
      ELSE @pL
    END
  FROM n;
  SET @done = @done + @n;
{pause}END
PRINT 'inserted=' + CAST(@done AS VARCHAR(20));
"""


def mongo_workload(args, payloads: dict) -> str:
    first, second = THRESHOLDS[args.mode]
    paced = args.mode == "b1" and args.tick_ms > 0
    pause = f"    sleep({max(1, int(args.tick_ms))});\n" if paced else ""
    return f"""const count = {args.count};
const batch = {args.batch};
const last = db.orders.find({{_id: {{$type: 'number'}}}}).sort({{_id: -1}}).limit(1).toArray()[0];
const start = last ? Number(last._id) + 1 : 1000;
{js_payload_decls(payloads)}
let done = 0;
while (done < count) {{
  const n = Math.min(batch, count - done);
  const docs = [];
  for (let j = 0; j < n; j++) {{
    const idx = done + j;
    const x = (idx * 37) % 100;
    const tier = x < {first} ? 's' : (x < {second} ? 'm' : 'l');
    docs.push({{
      _id: start + idx,
      status: 'bench-mix-' + tier,
      amount: NumberDecimal('42.50'),
      updatedAt: new Date(),
      payload: tier === 's' ? pS : (tier === 'm' ? pM : pL)
    }});
  }}
  db.orders.insertMany(docs, {{ ordered: true }});
  done += n;
  if (done < count) {{
{pause}  }}
}}
print('inserted=' + done);
"""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=["mssql", "mongo"])
    parser.add_argument("--mode", choices=["b1", "b3"], required=True)
    parser.add_argument("--count", type=int)
    parser.add_argument("--batch", type=int, default=0)
    parser.add_argument("--tick-ms", type=int, default=100)
    parser.add_argument("--seed", default=DEFAULT_SEED)
    parser.add_argument("--output", default="-")
    parser.add_argument("--tier-counts", action="store_true")
    args = parser.parse_args()

    if args.tier_counts:
        if not args.count or args.count <= 0:
            parser.error("--tier-counts requires a positive --count")
        print(json.dumps(tier_counts(args.mode, args.count)))
        return 0
    if not args.source:
        parser.error("--source is required")
    if not args.count or args.count <= 0:
        parser.error("--count must be positive")
    if args.batch <= 0:
        args.batch = 100 if args.source == "mssql" else 50
    args.batch = min(args.batch, args.count)
    payloads = {tier: payload_hex(tier, args.seed) for tier in TIER_BYTES}
    script = sql_workload(args, payloads) if args.source == "mssql" else mongo_workload(args, payloads)
    if args.output == "-":
        sys.stdout.write(script)
    else:
        with open(args.output, "w", encoding="utf-8") as f:
            f.write(script)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except BrokenPipeError:
        raise SystemExit(1)
