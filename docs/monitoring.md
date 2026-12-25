# Monitoring

## The job must be watched from outside

A machine that is switched off sends no alerts. Use at least one of these:

- `alerts.ping` with [healthchecks.io](https://healthchecks.io) or something like it, which
  complains when the ping stops coming.
- Prometheus with the rules below, which also notice when the metrics disappear.

`backup-guard check`, run hourly by cron, covers the simpler case that the backup job fails or never
starts on a machine that is otherwise fine.

## Prometheus

Choose one:

- **`metrics.textfile`** when you run `backup-guard run` from cron. Write to the folder that
  node_exporter reads (`--collector.textfile.directory`). The file is refreshed by `run` and
  `check`.
- **`metrics.listen`** with `backup-guard schedule`. It answers `/metrics`, and `/healthz` with 200 or
  503. There is no password on it and it names your databases, so keep it on a private address.

Every metric has a `server` label (`alerts.label`, or host and port). Where it applies, `type` is
`logical` or `physical`.

| Metric (`backup_guard_...`) | Meaning |
| --- | --- |
| `healthy`, `problems` | 1 if `backup-guard status` finds nothing wrong; number of problems |
| `checked_timestamp_seconds` | When these numbers were made |
| `last_good_timestamp_seconds`, `last_good_bytes`, `last_good_duration_seconds` | The newest good backup |
| `last_run_success`, `last_run_timestamp_seconds` | The newest run, good or not |
| `last_restore_test_success`, `..._timestamp_seconds`, `..._duration_seconds` | The last restore test |
| `last_offsite_timestamp_seconds`, `last_offsite_bytes` | The newest backup that is off-site |
| `last_offsite_test_success`, `..._timestamp_seconds`, `..._duration_seconds` | The last restore test of an off-site copy |
| `database_dump_bytes{database=...}` | Size of each database's newest dump |
| `backups`, `backups_bytes`, `storage_free_bytes` | How many are kept, their size, free space |
| `wal_received_timestamp_seconds`, `wal_behind_bytes` | With `physical.wal`: up to when all WAL is here; how much is not |
| `wal_complete`, `recovery_window_start_timestamp_seconds` | 1 if there is no hole in the WAL after the newest physical backup; the earliest moment to recover to |
| `last_recovery_test_success`, `..._timestamp_seconds`, `..._duration_seconds` | The last recovery to an exact moment |
| `wal_archive_bytes`, `wal_last_offsite_timestamp_seconds` | Size of the WAL kept here; when WAL was last copied off-site |
| `binlog_received_timestamp_seconds`, `binlog_behind_bytes`, `binlog_complete`, `binlog_archive_bytes`, `binlog_last_offsite_timestamp_seconds` | The same for the binary log of MySQL and MariaDB, with `binlog` |
| `info{version=..., engine=...}` | Version of backup-guard, kind of server |

Ready-made alert rules are in [examples/prometheus/alerts.yml](../examples/prometheus/alerts.yml).

## Reading the status

`backup-guard status` prints each problem in a sentence, exits 1 when there is one, and has `--json`
for scripts. The HTML page shows the same and says when it was made: if that is long ago, backup-guard
itself has stopped.
