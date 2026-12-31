# How it works

## The cycle

`backup-guard run` does this, one run at a time per storage folder. When WAL or a binary log is
received and the [recovery test](point-in-time.md#how-it-is-checked) is due, that comes first.

1. **Back up.** Each database is dumped into a `.partial` folder. Rows are counted in the same
   snapshot that `pg_dump` uses, while the output of `mysqldump` passes by, or by Data Pump itself,
   so the numbers describe exactly what is in the dump. When a physical backup is due, `pg_basebackup` copies the
   cluster, or [MySQL or MariaDB](mysql.md#copies-of-the-whole-server) its whole server. Those copies
   are started once before the run counts as good.
2. **Verify.** Files are forced to disk, hashed and read back. The folder gets its final name only
   when everything is written, so half a backup never looks like a whole one. With
   [encryption](encryption.md), each file is encrypted as soon as it is made, and is read back through that.
3. **Look at older backups again.** Any that were not checked for a week are read again, to find
   damaged disks before you need the backup.
4. **Restore-test** the new backup when a test is due, or when the last one failed.
5. **Copy off-site** every good backup that is not there yet.
6. **Prune**, then write the report and the metrics, and send alerts.

## Files

```
/var/backups/pg/
  2026-12-15T020000Z/          a run, named after its start (UTC)
    manifest.json              what was backed up, sizes, checksums, results of all checks
    globals.sql                users, roles and their rights
    shop.dump                  one pg_dump archive per database
    shop.sql.gz                or, for MySQL and MariaDB, one SQL file
    SHOP.dmp.gz                or, for Oracle, one Data Pump file per schema
    Shop.bak                   or, for SQL Server, its own backup of each database
    HDB.tar.gz                 or, for SAP HANA, the files of its backup of each tenant
  2026-12-15T021500Z/          a physical run
    manifest.json
    base.tar.gz  pg_wal.tar.gz  backup_manifest     an incremental one looks the same
    data.tar.gz                or, for MySQL and MariaDB, the whole data directory
  wal/7360000000000000000/     WAL of one cluster, named after its system identifier
    000000010000000000000005.gz
    incoming/                  what is being received, by pg_receivewal
  binlog/7b0f3a52-.../         binary log of one MySQL or MariaDB server
    20261215T013000Z/          one unbroken run of it
      binlog.000012.000000000004.gz
  state/                       latest restore test and off-site copy, per server
```

With [`backup.encryption`](encryption.md), `.age` is added to the names of all files with data in them.
`manifest.json`, `state/` and `backup_manifest` stay readable.

Off-site, each run is a folder with the same files (ending in `.age` when encrypted), the full
manifest as `run-manifest.json`, and a small `manifest.json` that is uploaded last. A folder
without it is an unfinished upload and does not count.

## When something is deleted, and when not

Retention keeps the newest good backup of each of the last N days, weeks and months **that have
one**, so backups do not expire while the job is stopped. Each server and each kind of backup is
counted separately. On top of that:

| Situation | What happens |
| --- | --- |
| The newest backup failed or is damaged | Nothing is deleted |
| The last restore test or recovery test failed | Nothing is deleted |
| A backup is dated in the future (wrong clock) | Nothing is deleted |
| No good backup exists | Nothing is deleted |
| The newest good backup, and the newest one that passed a restore test | Always kept |
| A kept [incremental backup](incremental.md) builds on it | Always kept |
| A backup fails a later check | Reported. It does not take the place of a good one, but stays as long as it would have stayed undamaged, because part of it may be the only copy of something |
| The manifest cannot be read | Reported, never deleted automatically |
| Files of a kept backup are missing | Counts as damaged, whatever the manifest says |
| WAL or binary log from after the start of the oldest backup that needs it and is still there | Never deleted, whatever state that backup is in |
| Off-site copies | Deleted only when there is no problem at all, here or off-site |

A deletion renames the folder first, so an interrupted one cannot leave something that looks like
a backup.

## What a restore test proves

**Dumps** are restored into a server you name. It must not be the server being backed up; that is
checked with the server's identity, not its address. For each database:

- the file matches its checksum, and it loads without errors
- every table is there
- row counts are equal. MySQL, MariaDB and Oracle: for every table. PostgreSQL: for tables up to
  `count_rows_max` rows; larger tables are compared with the server's own estimate, with a tolerance
- the numbers of indexes, constraints, views, sequences, functions, triggers and so on are equal
  (extensions and large objects for PostgreSQL; columns, partitions and events for MySQL and
  MariaDB; packages, types and partitions for Oracle)
- your SQL checks return true

Ownership and grants are not restored in the test, because the users do not exist there.

For SQL Server and SAP HANA, the server also checks every page or table of the copy with its own means, and rows
are exact for tables that nobody changed during the backup. More under
[SQL Server](sqlserver.md#the-restore-test) and [SAP HANA](hana.md#the-restore-test).

**Physical backups of PostgreSQL** are unpacked on the machine where backup-guard runs and started there. The copy
gets a configuration of its own: no network, no WAL archiving, no replication, no preloaded
libraries, and its tablespaces in new folders. Then:

- every file matches `backup_manifest`, and `pg_verifybackup` accepts the files and the WAL. An
  [incremental backup](incremental.md) is put together first, with all that it builds on
- the server starts and replays the WAL, and every database opens
- your SQL checks return true
- `pg_checksums` finds every page good, if the cluster uses data checksums

This needs the server programs of the same major version, and free space for the unpacked cluster.

**Physical backups of MySQL and MariaDB** are unpacked and started in the same way: on a private socket,
with no network, no events, no replication and no binary log, and with none of the original
configuration. Then:

- the archive matches its checksum and holds as many files and bytes as when it was made
- the server opens the copy, and every database is there
- `CHECK TABLE` finds every table good, which reads all pages and indexes
- your SQL checks return true, and the server stops in good order

**The WAL** gets a test of its own: a copy is recovered to one exact position, and every table must
have the rows that it had on the server at that position. See
[Recovery to an exact moment](point-in-time.md#how-it-is-checked).

**The binary log** of MySQL and MariaDB is tested in the same way, on the scratch server or with a
physical backup. See
[MySQL and MariaDB: recovery to an exact moment](mysql-point-in-time.md#how-it-is-checked).

**What no test proves:** that the data was right before the backup. Use SQL checks for facts you
know about your data, such as "the newest order is less than a day old".
