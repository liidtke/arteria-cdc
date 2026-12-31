# Backup sidecar + rewind drill

Run this every `backup.interval_ms` (default 5 min) beside Arteria. It calls `arteria ctl
snapshot` (consistent copy into Arteria's `backup_dir`) and ships it to S3 with `aws s3 sync`.
The snapshot path is `backup_dir/arteria-<ms>`. Keep local Arteria retention at 24-48h
(`min_age_ms`), while S3 retains the archive for 7-30 days with a bucket lifecycle rule.

Example systemd timer (host or sidecar container with both `arteria` and `aws` installed):

```ini
# /etc/systemd/system/arteria-cdc-backup.service
[Service]
Type=oneshot
Environment=ARTERIA_ADMIN=127.0.0.1:5681
ExecStart=/bin/sh -c '/usr/local/bin/arteria ctl --admin "$ARTERIA_ADMIN" snapshot && aws s3 sync /var/lib/arteria/backups/ s3://arteria-cdc-backups/arteria-snapshots/ --only-show-errors'
```

```ini
# /etc/systemd/system/arteria-cdc-backup.timer
[Timer]
OnBootSec=2min
OnUnitActiveSec=5min
Persistent=true
```

`engine/backup.blood` models the same plan (`backup_plan`, `parse_snapshot_ms`,
`latest_snapshot_ms`, `rewind_plan`) and is tested in `engine/backup_tests.blood`. In
particular, `rewind_plan` computes the source rewind reference as
`reference_ms = max(snapshot_ms - safety_margin_ms, 0)` (clamped at zero), and its
restore/rewind/verify commands are the ones used below.

A snapshot directory `arteria-<ms>` is a copy of Arteria's `data_dir`: it must contain
`topology.json` and, for every topic/partition in that topology, one or more segment files
`topics/<topic>/<partition>/<20-digit-base>.log` (sealed segments also have `<base>.idx`).

## Rewind drill (AZ/EBS loss)

1. Stop `arteria` and `arteria-cdc`.
2. Restore into a staging directory, not directly over the live `data_dir`:
   `aws s3 sync s3://arteria-cdc-backups/arteria-snapshots/ /var/lib/arteria/backups/restore/ --only-show-errors`.
3. Select the snapshot directory explicitly (`arteria-<ms>`). If you restore an older snapshot
   while newer ones exist in S3, keep using that older snapshot's timestamp for the rewind
   reference; never use the newest timestamp from the bucket.
4. Validate the staged snapshot before touching the broker data volume. Fail closed if any
   check fails (missing/corrupt object or partial restore):

   ```sh
   python3 - /var/lib/arteria/backups/restore/arteria-<ms> <<'PY'
   import json, re, struct, sys
   from pathlib import Path
   root = Path(sys.argv[1])
   topo = json.loads((root / "topology.json").read_text())  # must exist and parse
   assert topo.get("version") == 1
   for t in topo["topics"]:
       tdir = root / "topics" / t["name"]
       assert {p.name for p in tdir.iterdir() if p.is_dir()} == {str(i) for i in range(t["partitions"])}
       for i in range(t["partitions"]):
           logs = sorted((tdir / str(i)).glob("[0-9]" * 20 + ".log"))
           assert logs, f"missing segment for {t['name']}/{i}"
           for log in logs:
               raw = log.read_bytes()[:16]
               assert len(raw) == 16 and raw[:4] == b"ARTL", f"bad/truncated segment {log}"
               magic, version, _reserved, base = struct.unpack(">4sHHQ", raw)
               assert version == 1 and base == int(log.name[:20]), f"bad header in {log}"
   print("snapshot validation ok")
   PY
   ```

   A snapshot that fails validation must not be copied into `data_dir` and the broker must not
   be started against it. The active `data_dir` and its topics remain untouched; inspect the
   staging directory and re-sync or pick another snapshot.
5. Only after validation passes, replace Arteria's `data_dir` (keep the previous `data_dir`
   aside until verification finishes) and start Arteria; wait for `/ready` on the admin port.
6. Rewind the CDC source checkpoint before the replay gap:

   ```sh
   arteria-cdc rewind --config /etc/arteria-cdc/arteria-cdc.toml --source siscred --from-ms <reference_ms>
   # or, when the source's earliest retained position is the safe floor:
   arteria-cdc rewind --config /etc/arteria-cdc/arteria-cdc.toml --source siscred --earliest
   ```

   `reference_ms` is `max(restored_snapshot_ms - safety_margin_ms, 0)`; when the subtraction
   clamps to zero pass `--from-ms 0` (or `--earliest`). `rewind` deletes the producer checkpoint
   and snapshot state and writes an audit entry under `cdc:v1:rewind:<source>` with `source`,
   `at_ms`, `mode` (`from_ms` or `earliest`), `from_ms`, and `previous_checkpoint`. The next
   `run` replays from the source's earliest retained position. Verify the audit entry and that
   `cdc:v1:checkpoint:<source>` is gone before starting the engine.
7. Start `arteria-cdc run`, check `arteria-cdc status --config /etc/arteria-cdc/arteria-cdc.toml`,
   and verify consumer watermarks and replay counts before re-enabling traffic.

## Restore failure runbook

The restore path is **stage -> validate -> swap**, never sync straight into `data_dir`. Keep the
existing `data_dir` and broker process in place until the staged snapshot has passed validation.

- **Missing S3 object / missing snapshot prefix**: `aws s3 sync` into staging may succeed with a
  partial tree (or fail if the key is absent). If `topology.json` or a topic partition/segment
  is missing, the validation step exits non-zero and prints e.g. `restore validation failed:
  missing required object topology.json` or `missing topic directory ...`. Do not swap the
  staged directory or wipe `data_dir`; re-sync from `s3://arteria-cdc-backups/arteria-snapshots/`
  and verify the object list before retrying, or restore another known-good `arteria-<ms>`.
- **Corrupt topology.json**: validation rejects it (`corrupt topology.json`). Arteria itself
  also refuses to start and exits non-zero with `topology.json is damaged or from another
  version`. Quarantine the bad snapshot, recover a good copy from S3 (or another snapshot), and
  keep the existing broker data intact.
- **Corrupt or truncated segment**: validation rejects bad magic (`not an Arteria segment`),
  invalid header/version, or a header shorter than 16 bytes (`truncated restore`). Arteria's
  broker refuses corrupt segment headers with `Error.Corrupt ... not an Arteria segment` and
  exits non-zero; a tiny/truncated tail of the last segment can otherwise look like crash
  recovery, so never point the broker directly at an unvalidated staging directory.
- **Partial restore**: only `topology.json` (or only some topics) copied into staging fails
  validation before swap; the broker is never started with an empty or half-restored topology.
  If a broker was already started against a bad copy by mistake, stop it, preserve the bad
  directory for inspection, restore the last known-good `data_dir`, and redo the staged restore.
- **Existing data protection**: failed restore/validation commands leave the live data volume
  unchanged. Do not delete the previous `data_dir` until the broker is `/ready`, the original
  topics/messages are readable, and the rewind replay has caught up.

Keep the source retention window (SQL Server CDC cleanup, MongoDB oplog, MariaDB binlog) larger
than the backup interval + safety margin. For PostgreSQL, lag `confirmed_flush_lsn` behind the
last successful snapshot instead of rewinding the slot.

`tests/integration/scripts/run-restore-failures.sh` exercises these variants live against
compose MinIO/S3 (older snapshot restore + zero/earliest rewind audit, plus missing/corrupt/
truncated objects and partial restores failing closed without changing the existing broker
data).
