# PostgreSQL: recovery to an exact moment

A backup from last night does not bring back what was written this morning. PostgreSQL writes every
change into its WAL (write-ahead log) first. When backup-guard receives the WAL all the time, a physical
backup and the WAL after it lead to **any moment since that backup**: a minute before the wrong
`DELETE`, or seconds before the disk died.

This page is about PostgreSQL. [MySQL and MariaDB](mysql-point-in-time.md) have one of their own. It is always for the whole server, not for a single database.

## Turning it on

```yaml
backup:
  storage: /var/backups/pg
physical:
  every: 1w
  wal: {}
```

Then receive the WAL in one of two ways:

- **`backup-guard schedule`** does it by itself, beside the backup cycle.
- **With cron or a timer**, run `backup-guard receive-wal` as a service that is always on. There is a
  [systemd unit](../examples/systemd/backup-guard-wal.service) for it.

The user needs what physical backups need: the `REPLICATION` attribute, a `replication` line in
`pg_hba.conf`, and `wal_level` at `replica` (the default) or `logical`. One more replication slot
(`max_replication_slots`) and one more connection (`max_wal_senders`) are used.

**Only backups that were made after receiving had begun can be used.** So take one at once:

```bash
backup-guard doctor
backup-guard backup --type physical
backup-guard status            # Recovery to any moment: from ... until 3.1s ago
```

### Your server's disk

A replication slot makes the server keep its WAL until backup-guard has it. Nothing is lost while
backup-guard is down for an hour, but if it never comes back, the WAL fills the disk of the server. Set a
limit there, for example a quarter of the free space:

```sql
ALTER SYSTEM SET max_slot_wal_keep_size = '50GB';
SELECT pg_reload_conf();
```

Beyond the limit the server lets go. backup-guard then begins again at the present, reports the hole in
the WAL, and the next cycle takes a new physical backup, from which recovery is possible again.

When you stop using this for good, remove the slot:
`SELECT pg_drop_replication_slot('backup_guard');`

## Going back

Choose one:

| Option | Goes to |
| --- | --- |
| `--to-time '2026-12-25 14:05:00+01:00'` | Everything that was committed up to then. The time zone is required (`Z` is UTC) |
| `--to-name before-migration` | A point that you marked with `SELECT pg_create_restore_point('before-migration');` |
| `--to-lsn 1/6F2A0C8` | Everything before this position in the WAL |
| `--to-latest` | All that has been received |

```bash
backup-guard restore-cluster -D /var/lib/postgresql/17/restored --to-time '2026-12-25 14:05:00+01:00'
pg_ctl -D /var/lib/postgresql/17/restored start
```

The first command takes the newest backup from before that moment, reads the WAL to see that the
moment can be reached, unpacks the backup into the **new** folder and writes the settings. The second
one replays the WAL, stops there, and opens the server for writing. Follow its log: `recovery stopping`
says where it stopped, `archive recovery complete` that it is open. The running server is not touched,
so you can take the rows that you need from the restored one with `pg_dump` or `COPY`.

Read [what to check before you start it](restore.md#the-whole-server-from-a-physical-backup) as well.

**You don't know the exact moment?** Add `--pause`. The server stays read-only at that moment, so you
can look. `SELECT pg_wal_replay_resume();` opens it for writing. If it was too late, repeat the command
with an earlier time and another folder.

**Finding out when it happened:** `pg_waldump` shows the time of each transaction. The WAL files are
in `<storage>/wal/`, packed with gzip.

### When the backup server is gone too

```bash
backup-guard fetch --wal -o /srv/recovery --identity secret.key
backup-guard restore-cluster --from /srv/recovery/2026-12-20T020000Z -D /srv/data --to-latest
```

See [Restoring](restore.md#the-backup-server-is-gone-too) for the config that this needs.

### After a restore

The restored server goes on under a new timeline, and has another history from here on. When it
takes the place of the original one, point backup-guard to it. It follows by itself, and a new physical
backup is a good idea.

### Without backup-guard

Decrypt the backup and the WAL, if they are [encrypted](encryption.md#without-backup-guard). Unpack the backup
[by hand](restore.md#without-backup-guard). Then add this to `postgresql.auto.conf`
in the data directory, with an empty file named `recovery.signal` next to it:

```
restore_command = 'gunzip -c "/var/backups/pg/wal/7360000000000000000/%f.gz" > "%p"'
recovery_target_time = '2026-12-25 13:05:00+00'
recovery_target_action = 'promote'
```

The newest one or two files are in the sub-folder `incoming`. The very last one, ending in
`.gz.partial`, has to be unpacked into `pg_wal` by hand and filled up to its full size (usually 16 MB):
`gunzip -c FILE.gz.partial > FILE; truncate -s 16M FILE`.

## How much can be lost

- **The database server dies:** what was written in the last moments, usually less than a second. backup-guard
  receives WAL as it is written, but does not make transactions wait for it.
- **Both machines die:** what was not off-site yet. Finished WAL files (16 MB) are copied at once, the
  unfinished one every `offsite_every`.
- **WAL-free writes:** `UNLOGGED` tables are empty after a recovery. That is how PostgreSQL works.

## How it is checked

- Each WAL file is read to its end when it is complete, and its first page has to say that it is the
  right part of the right cluster. The whole archive is read again every `backup.reverify_every`.
- The files are numbered, so a hole is noticed, and `status`, `check` and the metrics report it.
- `check` reports when the newest WAL is older than `max_lag`.
- **The recovery test** proves that all of it works together. Once a week, backup-guard notes one exact
  position in the WAL and a checksum of every table at that position (tables up to
  `backup.count_rows_max` rows, in the ten largest databases). It recovers a copy of the newest physical
  backup to that position, with the WAL of the whole week, and compares every table: the same number of
  rows with the same contents. The time that this takes is what a real recovery takes.
  `backup-guard restore-test --wal` does it now.

## Tablespaces

When a tablespace was created after the backup, PostgreSQL creates it again during recovery, **in its
original folder**. On the machine of the original server that would be the folder that is in use there.
backup-guard looks for this in the WAL first and refuses. Take a new physical backup after
`CREATE TABLESPACE`.

## Size and speed

The WAL is packed with fast gzip, and kept from the start of the oldest physical backup that you keep.
So `physical.retention` decides how far back you can go and how much space that takes. A busy server
can write more WAL in a week than it has data: look at `pg_stat_wal`, or at the size that `status`
shows after a day. More frequent physical backups make recovery faster, and
[incremental ones](incremental.md) make that cheap.

For very large or very busy servers, [pgBackRest](https://pgbackrest.org) is the better choice: it
receives and replays WAL in parallel.
