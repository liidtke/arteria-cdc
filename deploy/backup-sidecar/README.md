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
`latest_snapshot_ms`, `rewind_plan`) and is tested in `engine/backup_tests.blood`.

## Rewind drill (AZ/EBS loss)

1. Stop `arteria` and `arteria-cdc`.
2. `aws s3 sync s3://arteria-cdc-backups/arteria-snapshots/ /var/lib/arteria/restore/ --only-show-errors`.
3. Restore the newest `arteria-<ms>` snapshot into Arteria's `data_dir` and start Arteria; wait
   for `/ready` on the admin port.
4. Rewind the CDC source checkpoint before the replay gap:
   `arteria-cdc rewind --config /etc/arteria-cdc/arteria-cdc.toml --source siscred --from-ms <snapshot_ms - safety_margin_ms>`
   (or `--earliest` to replay from the source's earliest retained position). This deletes the
   producer checkpoint and snapshot state and writes an audit entry under `cdc:v1:rewind:<source>`.
5. Start `arteria-cdc run`, check `arteria-cdc status --config ...`, and verify consumer
   watermarks and replay counts before re-enabling traffic.

Keep the source retention window (SQL Server CDC cleanup, MongoDB oplog, MariaDB binlog) larger
than the backup interval + safety margin. For PostgreSQL, lag `confirmed_flush_lsn` behind the
last successful snapshot instead of rewinding the slot.
