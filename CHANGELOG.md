# Changelog

## 0.11.0

Backups of **Microsoft SQL Server** and **SAP HANA**, with restore tests and restore commands. Configs work as before.

0.10.1 was never released on its own, so this version also brings its fix for Oracle: when the server refuses to
start an export or import with `ORA-31626`, because another Data Pump job starts or ends in that moment, backup-guard
now tries again.

### Added

- `engine: sqlserver`: a full copy-only backup of each database, made by the server with checksums and checked again
  right after. The restore test runs `DBCC CHECKDB` and compares tables, rows and objects. Logins and server roles are
  saved too. Read [SQL Server](docs/sqlserver.md) first: both sides need a folder that they share. The Docker image is
  `sqlserver`.
- `engine: hana`: a complete data backup of each tenant. The restore test recovers it into a new tenant and has HANA
  check the catalog and all tables. Read [SAP HANA](docs/hana.md) first, above all what this means for
  [other backups of the same system](docs/hana.md#other-backups-of-the-same-system), and how to install SAP's driver,
  which is not part of the package or the images.
- `source.server_dir`, `source.local_dir`, `source.tenant_user` and `source.tenant_password_env` for these two.

### Changed

- Oracle: when the server cannot count the rows of a table for the comparison with the export, the log now says so as
  a warning. Until now, only the debug log did.


## 0.10.1

### Fixed

- Oracle sometimes refuses to start an export or import with `ORA-31626: job does not exist`, when another Data
  Pump job on the same server starts or ends in that moment. The backup failed then. Now backup-guard tries again.


## 0.10.0

Backups of **MySQL 5.5, 5.6 and 5.7**, with restore tests and recovery to an exact moment. Configs work as
before.

If you use `binlog` with MySQL, any version, update: see the first point under Fixed.

This is the first release since 0.6.0, so it also brings what 0.6.1 to 0.9.0 added: a package and ready Docker
images, copies of whole MySQL and MariaDB servers, incremental backups for PostgreSQL 17 and newer, and encrypted
local backups. The [changelog](CHANGELOG.md) has all of it.

### Added

- MySQL 5.5, 5.6 and 5.7 as source and as scratch server. Read [what they do not
  get](docs/mysql.md#mysql-55-56-and-57): copies of the whole server and `block_ddl` need MySQL 8.0.
- The Docker image `mysql-5.7`, with the client programs of that version.
- Dumps and the binary log of MySQL 5.x can be restored on MySQL 8.0, so its scratch server can show whether
  [a move to 8.0](docs/mysql.md#moving-to-mysql-80) works with your data.
- A clear error when a server speaks only a kind of TLS that is no longer safe.

### Fixed

- With `binlog`, a backup of a busy MySQL server could hold up other statements. While one statement waited
  for a row that another transaction had locked, everybody who used the same table waited as well, until that
  was over: up to 50 seconds with the default settings, again for each attempt. `mysqldump` stops the writes in
  this way when it is asked for its position. Now backup-guard does that itself, and lets go after a second.
- With `binlog`, the programs may be newer than the server: `mysqldump` 8.4 and later can be used for MySQL 8.0.
- A folder on the `PATH` that backup-guard may not look into no longer stops the search for the server programs.


## 0.9.0

**Encrypted local backups**: dumps, copies of whole servers, WAL and binary log, for all databases. Configs work
as before; `backup.encryption` turns it on. Read
[If the secret key is lost, the backups are lost](docs/encryption.md#if-the-secret-key-is-lost-the-backups-are-lost)
first.

### Added

- `backup.encryption`: each file is encrypted in the age format as soon as it is made, for one or more public keys.
  No secret key is needed for that, nor for retention, checksums, off-site copies or receiving WAL and binary logs.
  With `identity_file`, restore tests and recovery tests work as before. `work_dir` keeps the files off the backup
  disk until they are encrypted.
- Files that are encrypted already go off-site as they are, and `remote.encryption` is not needed any more to
  protect the rest there.
- `encrypt` encrypts backups, WAL and binary logs from before. They also stay usable as they are, together with
  encrypted ones.
- `--identity` for `restore`, `restore-cluster`, `restore-server`, `restore-test` and `verify`.
- `decrypt` opens one file by hand, for where there is no `age` program.
- `doctor` checks that the secret key fits, who can read it, and where it is, and lists what is not encrypted yet.

### Changed

- When `backup.encryption` is set, the restore tests need `backup.encryption.identity_file` or have to be turned off.

Versions before 0.9 cannot read encrypted local backups, and would report them as damaged.

## 0.8.0

**Incremental physical backups** for PostgreSQL 17 and newer: only what has changed since the last one.
Configs work as before; `physical.full_every` turns them on. See
[PostgreSQL: incremental backups](docs/incremental.md).

### Added

- `physical.full_every`: a full physical backup only this often, and incremental ones in between. When the
  server cannot say what has changed, or anything is wrong with the last backup, a full one is made, and
  the message says why. Servers older than 17 always get full ones.
- Restore tests, recovery tests and `restore-cluster` put an incremental backup and those it builds on
  together, with `pg_combinebackup`. `--work-dir` chooses where the pieces go.
- Retention never deletes a backup that a kept one builds on, and prefers full ones for the weekly and
  monthly places. A backup that builds on a damaged or missing one counts as damaged.
- `push` copies whatever a backup builds on before it, and `fetch` brings it back too.
- `doctor` checks `summarize_wal`, `wal_summary_keep_time` and `pg_combinebackup`.

### Changed

- `delete` refuses a backup that others build on, unless `--force` is given.

Versions before 0.8 do not know incremental backups and would treat them as full ones. Before you go
back to one, set `full_every: null`, take a full backup and delete the incremental ones.

## 0.7.0

**Copies of the whole server** for MySQL and MariaDB, for a fast way back. Configs work as before; a
`physical` section turns them on. See
[Copies of the whole server](docs/mysql.md#copies-of-the-whole-server).

### Added

- Physical backups of MySQL through its clone plugin, over the network, and of MariaDB with
  `mariadb-backup`. Each copy is started once before the run counts as good. Verification, retention,
  off-site copies, alerts, the report and the metrics treat them like those of PostgreSQL.
- A restore test for them that needs no scratch server: the copy is started in isolation, and the server
  checks every table. `run` does it once a week.
- `restore-cluster` unpacks such a copy, ready to be started. With `binlog`, `--to-time`,
  `--to-position` and `--to-latest` take it to any later moment.
- The recovery test takes turns between dumps and copies, and `restore-test --binlog --type physical`
  chooses. With `logical: false`, it needs no scratch server any more.
- The Docker images for MySQL and MariaDB hold the server programs, which copies need.

### Changed

- The binary log is kept from the start of the oldest backup of either kind.
- `doctor` leaves out the checks for dumps when `logical` is `false`.
- Errors of long-running programs show the end of what they printed, where the reason is.

## 0.6.1

**Installing takes one command.** The program itself works as in 0.6.0.

### Added

- A package for `pip` and `pipx`, attached to each [release](https://github.com/adnannazir/backup-guard/releases).
- Ready Docker images for x86-64 and ARM64, `ghcr.io/adnannazir/backup-guard`, with one tag for each
  version of PostgreSQL, MySQL and MariaDB, and one for Oracle.

### Changed

- `docker build .` now takes the programs of PostgreSQL 19, which also save servers from 14 on. For
  restore tests of physical backups, choose the version of your server with `PG_MAJOR`, as before.

## 0.6.0

**Recovery to an exact moment** for MySQL and MariaDB. Configs work as before; `binlog: {}` turns it on.

### Added

- `backup-guard receive-binlog`, and `schedule` by itself, receive the binary log all the time as a
  replica does, compare each event with its checksum, and copy the log off-site. The archive holds the
  server's own files, byte for byte. No `mysqlbinlog` is needed. See
  [MySQL and MariaDB: recovery to an exact moment](docs/mysql-point-in-time.md).
- `restore-server --to-time`, `--to-position` and `--to-latest` recover all databases, or some of them,
  on an empty server. The log is read first, so a moment that cannot be reached, and anything that cannot
  be replayed, is reported before a server is touched.
- A weekly recovery test on the scratch server: everything is recovered to one exact position, and every
  table is compared with what the server held there. `restore-test --binlog` does it now.
- `fetch --binlog` brings the log back from off-site storage.
- `status`, `check`, `doctor`, the report and the metrics cover the binary log as they cover WAL.

### Changed

- The `mysql` extra also installs `zstandard` on Python before 3.14, to read compressed transactions.

## 0.5.0

**Recovery to an exact moment** for PostgreSQL. Configs work as before; `physical.wal: {}` turns it on.

### Added

- `backup-guard receive-wal`, and `schedule` by itself, receive the WAL all the time through a
  replication slot, check each file, and copy it off-site. See
  [Recovery to an exact moment](docs/point-in-time.md).
- `restore-cluster --to-time`, `--to-name`, `--to-lsn` and `--to-latest`, with `--pause`, `--timeline`,
  `--wal-dir` and `--bin-dir`. The WAL is read first, so a moment that cannot be reached is reported at
  once and not after hours of replay.
- A weekly recovery test: a copy is recovered to one exact position, and every table is compared with
  what the server held there. `restore-test --wal` does it now.
- `fetch --wal` brings the WAL back from off-site storage.
- `status`, `check`, `doctor`, the report and the metrics say how far back and how close to the present
  recovery is possible, and report a hole, a delay or a failed test.
- `run` takes a physical backup at once when there is a hole in the WAL after the last one.

### Fixed

- Physical backups: when a tablespace was created while the backup was being made, starting the copy
  on the original machine would have used the folder of the running server. The restore test and
  `restore-cluster` now refuse such a backup.

### Changed

- Restore tests of physical backups also need `pg_waldump`, which comes with the server programs.

## 0.4.0

Backups of **Oracle Database** (18c to 26ai). Configs for the other databases work as before.

### Added

- `source.engine: oracle`, with `source.service` and `source.directory`. Each schema is exported with
  Data Pump at one point in time, copied off the server over the database connection, and deleted
  there. No Oracle software is needed on the machine of backup-guard. See
  [Oracle Database](docs/oracle.md).
- Verify, restore tests on a scratch server, retention, encrypted off-site copies, `restore`, `fetch`,
  `doctor`, alerts, metrics and the report work for Oracle too.
- `tests/run-oracle.sh`, and tests on Oracle 18c, 21c and 26ai.

### Not included

- RMAN, whole-server copies and point-in-time recovery for Oracle.

## 0.3.1

### Fixed

- MySQL and MariaDB: the backup failed when an account was dropped while the accounts were being
  read. They are now read again.

## 0.3.0

Backups of **MySQL** (8.0 to 26.10) and **MariaDB** (10.11 to 12.3). Configs for PostgreSQL work as
before.

### Added

- `source.engine: mysql` or `mariadb`. Everything that PostgreSQL dumps have works for them too:
  consistent backups, verify, restore tests on a scratch server, retention, encrypted off-site
  copies, `restore`, `fetch`, `doctor`, alerts, metrics and the report. See
  [MySQL and MariaDB](docs/mysql.md).
- Every row in a MySQL or MariaDB dump is counted while it is written, so restore tests compare exact
  numbers for tables of any size.
- Missing rights that would leave triggers, events or procedures out of a dump without a word are
  an error.
- `Dockerfile.mysql`, a demo for MySQL, and `tests/run-mysql.sh`.
- `source.ssl_ca` for all engines; `backup.mysqldump_args` and `backup.block_ddl` for MySQL and
  MariaDB.
- The label `engine` on the metric `backup_guard_info`.

### Changed

- `source.sslmode` accepts only the values that exist, instead of failing at the first connection.

### Not included

- Whole-server copies and point-in-time recovery for MySQL and MariaDB.

## 0.2.0

**New name:** pgbackup-guard is now backup-guard, and the command `pgguard` is now `backup-guard`.
See [Upgrading from 0.1](docs/upgrade-0.2.md).

### Fixed: could lose a good backup

- One failed read during `verify --all`, for example from a disk that was briefly away, marked good
  backups as bad, and the next run deleted them.
- A backup with a damaged or missing `manifest.json` was deleted although its dumps were fine.
- Two servers that shared a storage folder used up each other's retention places.
- Pruning went on after a failed restore test, after a wrong clock had dated a backup in the
  future, and when files of the backups to keep were missing.
- A deletion that was interrupted could leave a folder that still looked like a good backup.

### Fixed: could call a bad backup good, or stay silent

- A full disk or another unexpected error during `run` ended without an alert. So did a hanging
  `pg_dump`, because every later run stopped at the lock.
- The server being backed up was accepted as the scratch server.
- Databases with similar names, such as `a/b` and `a_b`, were written to the same file.
- Tables missing from a dump were not noticed. Excluded and extension tables, on the other hand,
  made a restore test fail.
- SQL checks for a database that was not in the backup were skipped silently.
- An alert that could not be delivered did not change the exit code.
- With a socket folder as `source.host`, results of restore tests were lost when their backup was
  pruned.
- With PostgreSQL 17 client programs and an older scratch server, every restore test failed.

### Fixed: security

- A password inside `restore_test.target` was visible in the process list during a restore test.
- Dumps were readable for every user of the machine.
- Config errors could print values of secret variables. Client programs received unrelated secrets.
- Names and error messages were not escaped in the HTML report and in Slack messages.

### Added

- Physical backups with `pg_basebackup`, checked against `backup_manifest` and tested by starting an
  isolated copy of the cluster.
- Off-site copies in S3-compatible storage, encrypted in the age format, with their own retention
  and restore tests.
- `restore`, `restore-cluster`, `list`, `delete`, `push`, `fetch`, `keygen` and `metrics` commands.
- Prometheus metrics as a text file or over HTTP, and example alert rules.
- Restore tests also compare indexes, constraints, views, sequences, functions, triggers,
  extensions and large objects, and keep the original encoding and locale.
- Kept backups are read again every week to find damaged files.
- `schedule.at` for a fixed time of day; timeouts for hanging programs; `backup.require_mount`;
  zstd and lz4 compression; an alert when a database disappears.
- Support for PostgreSQL 18 and 19.

## 0.1.0

First version: `pg_dump` backups with checksums, restore tests, retention, alerts, status, HTML
report, Docker image and demo.
