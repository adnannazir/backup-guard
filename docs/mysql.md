# MySQL and MariaDB

## Versions

| Server | Versions tested |
| --- | --- |
| MySQL | 5.5, 5.6, 5.7, 8.0, 8.4, 9.7, 26.10 |
| MariaDB | 10.11, 11.4, 11.8, 12.3 |

backup-guard uses the client programs of the database: `mysqldump` and `mysql`, or `mariadb-dump`
and `mariadb`. They have to be of the server's version or newer. For [MySQL 5.x](#mysql-55-56-and-57),
that means programs of 5.7 or 8.0. The two families are not mixed:
use `engine: mysql` with MySQL's programs and `engine: mariadb` with MariaDB's.
[Copies of the whole server](#copies-of-the-whole-server) also need the server program, of the same
version. The Docker images have all of them, except that the one for MySQL 5.7 has no server program,
because a server that old cannot be copied.

Percona Server, Amazon RDS, Aurora and other managed services speak the same language, but have not
been tested. `backup-guard doctor` and a restore test show you whether yours works.

## MySQL 5.5, 5.6 and 5.7

Dumps, restore tests, [recovery to an exact moment](mysql-point-in-time.md), encryption and off-site copies
work as they do for MySQL 8. Tested with 5.5.62, 5.6.51 and 5.7.44, the last release of each. MySQL 5.1 and
older are refused.

**These servers get no security updates any more**: 5.5 since 2018, 5.6 since 2021, 5.7 since 2023. Good
backups do not change that. They do make [the move to 8.0](#moving-to-mysql-80) easier to try.

What an old server does not get:

| | 5.5 | 5.6 | 5.7 |
| --- | --- | --- | --- |
| [Copies of the whole server](#copies-of-the-whole-server): `physical` ends with an error | no | no | no |
| `backup.block_ddl`: the backup ends with an error | no | no | no |
| Recovery to a time | whole seconds | whole seconds | whole seconds |
| Checksums in the binary log. Without them, only damage to backup-guard's own files is noticed | no | yes | yes |

**Which programs.** In Docker, use the image `mysql-5.7` for all three. It exists for x86-64 only.
Its `mysqldump` and `mysql` need an OpenSSL (1.0.2) that gets no updates any more; nothing else in the image
uses that. The image `mysql-8.0` works as well, with one exception: programs of 8.0 and newer cannot pass on names of
databases, tables, routines, triggers or events with letters such as `ü`, unless the server's character
set is `utf8` or `utf8mb4`. backup-guard then stops with an error, and `doctor` names the first one. Values,
names of columns and comments are not affected. Without Docker, `mysqldump` 5.7 or 8.0 has to be
installed. The one that came with a 5.5 or 5.6 server is too old.

**Encrypted connections.** MySQL 5.5 speaks only an old kind of TLS that is no longer safe. If it has a
certificate, set `sslmode: disable`, and let nothing but a network that you trust lie between it and
backup-guard. This concerns the scratch server too.

**Accounts of 5.5 and 5.6.** These servers cannot lock an account. So without `include_role_passwords`,
`globals.sql` gives each one a password that nobody knows, instead of locking it. Load the file with
`mysql --force`, because it cannot skip accounts that exist: it reports an error for them and changes only
their rights. The file fits servers up to 5.7. On 8.0, create these accounts anew.

**The binary log** is off by default, and before 5.7.7 it holds statements instead of rows. For recovery to
an exact moment, set `log_bin`, `server_id` and `binlog_format = ROW`, and restart the server.

### Moving to MySQL 8.0

A dump of MySQL 5.x can be restored on 8.0, and so can the binary log after it. So the scratch server may
be of version 8.0. Then each restore test, and with `binlog` each recovery test, also tells you whether 8.0
takes your data:

```yaml
restore_test:
  target: "host=scratch-mysql-8.0 user=root"
```

Use the programs of 8.0 for that. backup-guard takes care of what 8.0 decides in another way: the mode
`NO_AUTO_CREATE_USER`, which it refuses, how a plain `TIMESTAMP` column behaves, and which collation
`utf8mb4` has when none is named. Whether your application works with 8.0 is another question. MySQL's own
upgrade checker (`util.checkForServerUpgrade()` in MySQL Shell) looks for what has changed.

Take the first step to 8.0, not to 8.4 or later. That has not been tested here.

## The backup user

```sql
CREATE USER backup_user@'%' IDENTIFIED BY '...';
GRANT SELECT, SHOW VIEW, TRIGGER, EVENT ON *.* TO backup_user@'%';
```

| Right | Without it |
| --- | --- |
| `SELECT` on everything | No tables, and no stored procedures and functions |
| `SHOW VIEW`, `TRIGGER`, `EVENT` | Views fail, and the server silently leaves out triggers and events |
| `BACKUP_ADMIN` (MySQL) or `RELOAD` (MariaDB) | Only needed for `backup.block_ddl` |
| `PROCESS` with `BACKUP_ADMIN` (MySQL), or with `RELOAD` and `BINLOG MONITOR` (MariaDB) | Only needed for [copies of the whole server](#copies-of-the-whole-server) |
| `REPLICATION SLAVE`, and `REPLICATION CLIENT` with `RELOAD` (MySQL) or `BINLOG MONITOR` (MariaDB) | Only needed for [recovery to an exact moment](mysql-point-in-time.md) |

backup-guard checks the first two rows before each dump and stops with an error if something is
missing. `SELECT` on `*.*` includes the accounts in `mysql.*`, which `globals.sql` is made from. For a user
who may only read some databases, set `backup.include_globals: false`.

## What a dump holds

- `shop.sql.gz`: one SQL file for each database, from one consistent snapshot
  (`--single-transaction`), with tables, views, triggers, events, procedures and functions. Reads
  and writes go on during the dump.
- `globals.sql`: the accounts, roles and rights of the whole server. Without
  `include_role_passwords`, the accounts in it are locked, because an account without a password
  would let anyone in.

Databases are saved one after the other, so each one is consistent in itself, but two databases of
the same server are not from the same moment.

Not saved: settings of the server (`my.cnf`), plugins, time zone tables and the system databases.

With `binlog` in the config, each dump also knows its position in the binary log, and
[recovery to any moment](mysql-point-in-time.md) can start from it. That also brings all databases to
the same moment.

## Copies of the whole server

A dump is loaded row by row, and every index is built again. For a large server, that takes hours. A
physical backup is a copy of the server's files: unpack it, start the server, done. On our test machine,
with one table of 4 million rows and three indexes (1 GB):

| | Dump: save | Dump: load | Copy: save | Copy: unpack and start |
| --- | --- | --- | --- | --- |
| MySQL 8.4 | 24 s | 71 s | 26 s | 8 s |
| MariaDB 11.8 | 27 s | 74 s | 22 s | 7 s |

The copy took more space, because it holds the indexes: 415 MB packed, and the dump 240 MB. Turn copies on
beside the dumps, or instead of them with `logical: false`:

```yaml
physical:
  every: 1w
```

It holds everything on the server, whatever `source.databases` says, with all accounts and their
passwords, at one single moment. It is tested once a week without a scratch server: backup-guard
starts the copy itself, where nobody else can reach it, opens each database, lets the server check
every table with `CHECK TABLE`, which reads all of its pages, and runs your SQL checks from
`physical.restore_test.checks`.

Two things are the same for both systems:

- **backup-guard must not run as root**, because the server programs refuse that.
- **Free space for one uncompressed copy** is needed while a backup is made and while it is tested, in
  the storage folder or in `physical.restore_test.work_dir`.

### MySQL

backup-guard uses MySQL's own clone plugin, which came with version 8.0.17. The copy comes over the network, through the same port as
everything else, so backup-guard can run anywhere. Needed once on the server:

```sql
INSTALL PLUGIN clone SONAME 'mysql_clone.so';
GRANT PROCESS, BACKUP_ADMIN ON *.* TO backup_user@'%';
```

`mysqld` has to be where backup-guard runs, from the same series as the server (such as 8.4) and not
older than it. A server before 8.0.37 needs the very same version, and before 8.0.17 there is no clone.
Reads and writes go on during the copy; `physical.max_rate` limits how fast it is made.

- **InnoDB tables only.** MySQL brings back other tables (MyISAM, CSV, ARCHIVE) without their rows. So
  the backup fails and names them, unless you list them in `physical.empty_tables`. Dumps have them.
- On Ubuntu, AppArmor allows `/usr/sbin/mysqld` only its usual folders, so it cannot start a copy in
  the storage folder. Use the Docker image, or allow the folder in
  `/etc/apparmor.d/local/usr.sbin.mysqld`.
- `sslmode: verify-full` is refused, because the clone checks who issued the server's certificate, but
  not the host name in it. `verify-ca` works.

### MariaDB

backup-guard uses `mariadb-backup`, which reads the files of the server. So it has to run **on the machine
of the server**, as a user who may read them, or with that folder mounted under the same path. With
Docker, both containers share the volume, and read-only is enough:

```bash
docker run -v mariadb-data:/var/lib/mysql:ro ... ghcr.io/adnannazir/backup-guard:mariadb-11.8 schedule
```

The user of the image has the number 999, like `mysql` in the image of MariaDB. The rights:

```sql
GRANT PROCESS, RELOAD, BINLOG MONITOR ON *.* TO backup_user@'%';
```

`mariadb-backup` and `mariadbd` have to be of the same series as the server. Tables of all engines are
copied, MyISAM and Aria too. `physical.max_rate` is not available.

### Neither can

- tables and tablespaces outside the data directory (`DATA DIRECTORY`, `CREATE TABLESPACE` with a full
  path). backup-guard refuses before it starts. Undo logs may be elsewhere; they end up in the copy.
- encryption at rest by the server
- copies of only what has changed. Every one is a full copy.

### Restoring a copy

```bash
backup-guard restore-cluster -D /var/lib/mysql-restored
```

This unpacks the newest copy into an empty folder, compares it with its checksum, and prints what the
server needs in its configuration. Then give the folder to the user of the server and start it:

```bash
chown -R mysql: /var/lib/mysql-restored
mysqld --datadir=/var/lib/mysql-restored --user=mysql
```

- The server has to be of the same series, and MySQL not older than the original.
- If the original server may still be running, or was a replica, start with
  `--skip-replica-start` (MariaDB: `--skip-slave-start`) and `--event-scheduler=OFF`.
- Tables of the MEMORY engine are empty, as after any restart.
- The configuration (`my.cnf`) is not in the backup. Keep a copy of it elsewhere.
- With `binlog` in the config, the copy can go on [to any later
  moment](mysql-point-in-time.md#from-a-copy-of-the-whole-server).

By hand, it is `mkdir new && tar -xzf data.tar.gz -C new`, and the settings are in `manifest.json` under
`server_settings`.

## The scratch server

It needs the same version as the source or a newer one, and a user who may create databases, such
as `root`. In Docker:

```bash
docker run -d --name scratch-db -e MYSQL_ROOT_PASSWORD=... mysql:8.4 --skip-log-bin
```

`--skip-log-bin` matters for MySQL, which otherwise writes everything a second time into its binary
log, and refuses to create stored functions (error 1418). Copies in a test never start events.
MariaDB's image has no binary log unless you ask for it.

## Good to know

- **FLOAT columns lose digits.** `mysqldump` and `mariadb-dump` write `FLOAT` values with 6
  significant digits, although the type can hold up to 9. This is how those programs work, in every
  tool that uses them. backup-guard names the first column it finds in `doctor`. `DOUBLE` and
  `DECIMAL` are saved exactly.
- **MyISAM, Aria and MEMORY tables** have no snapshots, so rows that change during the dump may be
  half old, half new. backup-guard warns and names them. Convert them to InnoDB, or back up when
  nobody writes.
- **Database names with quotes.** `mysqldump` fails for names that contain a quote character. The
  backup of that database fails loudly; the others are fine.
- **Large databases.** Loading SQL takes much longer than writing it. On our test machine, a table
  of 2 million rows (370 MB of SQL) took 13 seconds to save and 20 seconds to restore on MySQL 8.4,
  and 7 and 19 seconds on MariaDB 11.8. For hundreds of gigabytes, take
  [copies of the whole server](#copies-of-the-whole-server) as well.
- **Views that read from another database** cannot be tested, because the scratch server does not
  have that other database. The report says how many were left out.

### Changes to tables during a dump

`CREATE`, `ALTER` and `DROP` during a dump can spoil it. backup-guard compares the tables and other
objects before and after, and fails when something was added or removed. An `ALTER` that keeps the
numbers equal may not be noticed. If your applications change tables at any time, for example with
migrations at night, set `backup.block_ddl: true` (MySQL 8.0 or newer, MariaDB). Such statements then wait, on the whole server, until the dump of the current database has
finished. Reading and writing rows goes on.

## Restoring

```bash
export MYPW=...
backup-guard restore 2026-12-15T020000Z -d shop \
  --to "host=db.example.internal user=root" --password-env MYPW --as shop_restored
```

- **You only need some rows:** copy them from `shop_restored` into the live database with
  `INSERT INTO shop.orders SELECT * FROM shop_restored.orders WHERE ...`.
- **You want to replace the live database:** neither MySQL nor MariaDB can rename a database. Point
  the application at `shop_restored`, or drop the broken database (when you are sure) and restore
  without `--as`.
- **Definers.** Views, triggers and procedures belong to an account. If it does not exist on the
  new server, load `globals.sql` first, or add `--no-owner` to give everything to the connecting
  user.
- **Events** are switched off in a copy with another name, so that a job does not run twice.
  `ALTER EVENT ... ENABLE` starts them.

A whole server, on a new machine, is restored fastest from [a copy](#restoring-a-copy). From dumps:

```bash
mysql -u root -p < globals.sql                       # accounts and rights
backup-guard restore -d shop --to "host=127.0.0.1 user=root" --password-env MYPW
```

Repeat the last line for each database, or use [restore-server](mysql-point-in-time.md#going-back) if
you receive the binary log. Then give each account a password again:
`ALTER USER app@'%' IDENTIFIED BY '...' ACCOUNT UNLOCK;`, unless you saved the password hashes.
`globals.sql` also lists `root`, but does not change an account that exists already, apart from
giving it its old rights.

### Without backup-guard

```bash
age --decrypt -i secret.key -o shop.sql.gz shop.sql.gz.age      # off-site copies only
mysql -e 'CREATE DATABASE shop_restored'
gunzip -c shop.sql.gz | mysql --binary-mode shop_restored
```

Load a dump into an empty database only. It stops with an error at the first table that exists
already, so nothing is overwritten.
