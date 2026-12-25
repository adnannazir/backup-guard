# MySQL and MariaDB

## Versions

| Server | Versions tested |
| --- | --- |
| MySQL | 8.0, 8.4, 9.7, 26.10 |
| MariaDB | 10.11, 11.4, 11.8, 12.3 |

backup-guard uses the client programs of the database: `mysqldump` and `mysql`, or `mariadb-dump`
and `mariadb`. They have to be of the server's version or newer. The two families are not mixed:
use `engine: mysql` with MySQL's programs and `engine: mariadb` with MariaDB's.

Percona Server, Amazon RDS, Aurora and other managed services speak the same language, but have not
been tested. `backup-guard doctor` and a restore test show you whether yours works.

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
| `REPLICATION SLAVE`, and `REPLICATION CLIENT` with `RELOAD` (MySQL) or `BINLOG MONITOR` (MariaDB) | Only needed for [recovery to an exact moment](mysql-point-in-time.md) |

backup-guard checks the first two rows before each dump and stops with an error if something is
missing. `SELECT` on `*.*` includes the accounts in `mysql.*`, which `globals.sql` is made from. For a user
who may only read some databases, set `backup.include_globals: false`.

## What a backup holds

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
  and 7 and 19 seconds on MariaDB 11.8. For hundreds of gigabytes, use Percona XtraBackup or
  mariadb-backup, which copy files.
- **Views that read from another database** cannot be tested, because the scratch server does not
  have that other database. The report says how many were left out.

### Changes to tables during a dump

`CREATE`, `ALTER` and `DROP` during a dump can spoil it. backup-guard compares the tables and other
objects before and after, and fails when something was added or removed. An `ALTER` that keeps the
numbers equal may not be noticed. If your applications change tables at any time, for example with
migrations at night, set `backup.block_ddl: true`. Such statements then wait, on the whole server, until the dump of the current database has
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

A whole server, on a new machine:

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
