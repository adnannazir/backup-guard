# backup-guard

**PostgreSQL, MySQL, MariaDB, Oracle, SQL Server and SAP HANA backups that prove they can be restored.**

[![CI](https://github.com/adnannazir/backup-guard/actions/workflows/ci.yml/badge.svg)](https://github.com/adnannazir/backup-guard/actions/workflows/ci.yml)
![PostgreSQL 14 to 19](https://img.shields.io/badge/PostgreSQL-14%20to%2019-336791)
![MySQL 5.5 to 26.10](https://img.shields.io/badge/MySQL-5.5%20to%2026.10-00758f)
![MariaDB 10.11 to 12.3](https://img.shields.io/badge/MariaDB-10.11%20to%2012.3-c0765a)
![Oracle Database 18c to 26ai](https://img.shields.io/badge/Oracle-18c%20to%2026ai-c74634)
![SQL Server 2017 to 2025](https://img.shields.io/badge/SQL%20Server-2017%20to%202025-a91d22)
![SAP HANA 2.0](https://img.shields.io/badge/SAP%20HANA-2.0-0070f2)
![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

backup-guard backs up your database server, **restores the newest backup in a scratch place and
checks the data**, copies it encrypted to S3 storage, deletes old backups safely, and tells you the
moment anything goes wrong.

![Status report of the demo: healthy, restore tests passed, encrypted off-site copies](https://raw.githubusercontent.com/adnannazir/backup-guard/main/docs/report.png)

## Why

- **A backup you never restored is a guess.** Files can be truncated, corrupted or missing a
  table, and you find out on the worst day. backup-guard restores on a schedule, compares row
  counts with the source, and tells you how long it took.
- **Clean-up scripts delete the wrong things.** Retention here never touches your last good
  backup, and stops deleting altogether when something looks wrong.
- **Silent failures are the dangerous ones.** If the job stops running, hangs or crashes, you
  still get an alert.

## Try it in two minutes

```bash
git clone https://github.com/adnannazir/backup-guard
cd backup-guard/demo
docker compose up --build
```

This starts a database with generated shop data, a scratch server, a test mail inbox, and
backup-guard making a backup every 2 minutes.

| Open | What you see |
| --- | --- |
| http://localhost:8080 | The status report |
| http://localhost:8025 | The alert inbox |
| http://localhost:9748/metrics | Prometheus metrics |

Then break a backup on purpose and watch the alert arrive:

```bash
./break-backup.sh
```

The same for MySQL:

```bash
docker compose -f docker-compose.mysql.yml up --build
./break-backup.sh mysql
```

To see encrypted off-site copies as well (with PostgreSQL), start it with a local S3 server:

```bash
docker compose -f docker-compose.yml -f docker-compose.offsite.yml up --build
```

## What it does

| | |
| --- | --- |
| **Database dumps** | One for each database, with the database's own program: `pg_dump`, `mysqldump`, `mariadb-dump` or, for the schemas of Oracle, Data Pump. [SQL Server](https://github.com/adnannazir/backup-guard/blob/main/docs/sqlserver.md) and [SAP HANA](https://github.com/adnannazir/backup-guard/blob/main/docs/hana.md) make their own full backup of each database. Users and their rights are saved as well |
| **Copies of the whole server** | For fast recovery of everything at once: `pg_basebackup` for PostgreSQL, the clone plugin for [MySQL](https://github.com/adnannazir/backup-guard/blob/main/docs/mysql.md#copies-of-the-whole-server), `mariadb-backup` for MariaDB. With PostgreSQL 17 or newer, [most of them can hold only what has changed](https://github.com/adnannazir/backup-guard/blob/main/docs/incremental.md) |
| **Recovery to an exact moment** | Receives the WAL of PostgreSQL, or the binary log of MySQL and MariaDB, all the time, and brings the server back as it was at any second since a backup. How: [PostgreSQL](https://github.com/adnannazir/backup-guard/blob/main/docs/point-in-time.md), [MySQL and MariaDB](https://github.com/adnannazir/backup-guard/blob/main/docs/mysql-point-in-time.md) |
| **Verify** | SHA-256 of every file; each dump must be readable to its end, and so must each server copy; for PostgreSQL, every file has to match its own `backup_manifest`. Kept backups are read again every week |
| **Restore test** | Dumps are restored into a scratch server: every table, exact row counts of the very same dump, indexes, constraints, views, stored code, and your own SQL checks. Server copies are started in isolation, opened, and checked page by page. For the WAL and the binary log, a copy is recovered to one exact position and every table compared with what the server held there |
| **Off-site copy** | Any S3-compatible storage. Encrypted before it leaves with a public key, so the secret key does not have to be on the backup server. The off-site copy can be restore-tested too |
| **Encryption** | The backups on your own disk can be encrypted too, in the [age](https://age-encryption.org) format, together with the WAL and the binary log. Making them needs only a public key. [What to know first](https://github.com/adnannazir/backup-guard/blob/main/docs/encryption.md) |
| **Retention** | Daily, weekly and monthly, separately for dumps, server copies and off-site copies |
| **Restore** | One command for a database or a whole server, always into something new. It never overwrites |
| **Alerts** | Email, Slack, JSON webhook, healthchecks.io-style ping |
| **Monitoring** | Terminal status, HTML page, JSON, Prometheus metrics |

Nothing is locked in: the files are ordinary `pg_dump` archives, SQL or Data Pump files packed with gzip, backups that SQL Server or HANA made,
tar files of server copies, inside age files if you encrypt them, so you can
[restore by hand](https://github.com/adnannazir/backup-guard/blob/main/docs/restore.md#without-backup-guard) without this tool.

## Install

**Docker.** Pick the image with the version of your server. The database's own programs are in it:

```bash
docker pull ghcr.io/adnannazir/backup-guard:postgres-17
```

| Server | Tags |
| --- | --- |
| PostgreSQL | `postgres-14` to `postgres-19` |
| MySQL | `mysql-5.7` ([for 5.5 and 5.6 too](https://github.com/adnannazir/backup-guard/blob/main/docs/mysql.md#mysql-55-56-and-57)), `mysql-8.0`, `mysql-8.4`, `mysql-9.7`, `mysql-26.10` |
| MariaDB | `mariadb-10.11`, `mariadb-11.4`, `mariadb-11.8`, `mariadb-12.3` |
| Oracle | `oracle` |
| SQL Server | `sqlserver` |
| SAP HANA | none: [SAP's driver](https://github.com/adnannazir/backup-guard/blob/main/docs/hana.md#installing-saps-driver) has a license of its own, so install it with pip |

With the config [below](#configuration) in `backup-guard.yml`:

```bash
docker run --rm -v ./backup-guard.yml:/etc/backup-guard/backup-guard.yml:ro \
  -v backup-guard-backups:/var/lib/backup-guard/backups \
  -e SOURCE_PASSWORD -e SCRATCH_PASSWORD \
  ghcr.io/adnannazir/backup-guard:postgres-17 doctor
```

The images are for x86-64 and ARM64; `mysql-5.7` is for x86-64 only. To stay on one version of backup-guard, put it in front, like
`0.11.0-postgres-17`. `latest` is the image for PostgreSQL 19.

**pip.** Needs the client programs of your database on the PATH. For Oracle and SQL Server, none are needed:

```bash
pipx install "backup-guard[all] @ https://github.com/adnannazir/backup-guard/releases/download/v0.11.0/backup_guard-0.11.0-py3-none-any.whl"
```

In a virtual environment, use `pip install` with the same address. The package comes from the
[release](https://github.com/adnannazir/backup-guard/releases) here; it is not on PyPI.

`[all]` brings support for MySQL, MariaDB, Oracle and SQL Server, S3 and encryption. For SAP HANA, [add SAP's driver](https://github.com/adnannazir/backup-guard/blob/main/docs/hana.md#installing-saps-driver). Without it, you get PostgreSQL and
local backups. Run it as an ordinary user such as `postgres`, not as root.

`backup-guard doctor` checks the config, connections, rights, versions, disk and alert channels before
the first real run. Then start `backup-guard run` from [cron](https://github.com/adnannazir/backup-guard/blob/main/examples/cron), a
[systemd timer](https://github.com/adnannazir/backup-guard/tree/main/examples/systemd) or a [Kubernetes CronJob](https://github.com/adnannazir/backup-guard/blob/main/examples/kubernetes-cronjob.yml), or
keep `backup-guard schedule` running in a container.

## Configuration

For PostgreSQL:

```yaml
source:
  host: db.example.internal
  user: backup_user
  password_env: SOURCE_PASSWORD     # name of a variable; passwords never go in this file
  databases: all                    # or [shop, analytics]

backup:
  storage: /var/backups/pg
  min_free_space_gb: 20
  # encryption:                     # optional: encrypt the backups on this disk too
  #   recipients: [age1..., age1...]
  #   identity_file: /etc/backup-guard/secret.key

retention: {daily: 7, weekly: 4, monthly: 6}

restore_test:
  target: host=scratch-db user=postgres dbname=postgres   # another server, never production
  password_env: SCRATCH_PASSWORD
  every: 1d
  checks:
    - name: orders are fresh
      database: shop
      sql: select max(created_at) > now() - interval '24 hours' from orders

physical:                           # optional: copies of the whole server
  every: 1w
  wal: {}                           # optional: recovery to any moment

remote:                             # optional: off-site copies
  bucket: my-backups
  prefix: shop-prod
  region: eu-central-1
  encryption:
    recipients: [age1...]           # from `backup-guard keygen`; keep the secret key elsewhere

alerts:
  label: shop-prod
  slack: {webhook_env: SLACK_WEBHOOK_URL}
  ping: {url: "https://hc-ping.com/your-uuid"}
```

For MySQL, and with `engine: mariadb` for MariaDB, these parts are different:

```yaml
source:
  engine: mysql
  host: db.example.internal
  user: backup_user
  password_env: SOURCE_PASSWORD

backup:
  storage: /var/backups/mysql

restore_test:
  target: host=scratch-db user=root
  password_env: SCRATCH_PASSWORD

physical: {every: 1w}               # optional: copies of the whole server
binlog: {}                          # optional: recovery to any moment
```

For Oracle, a "database" is a schema:

```yaml
source:
  engine: oracle
  host: db.example.internal
  service: APPPDB
  user: backup_user
  password_env: SOURCE_PASSWORD
  databases: [SHOP, PAYROLL]

backup:
  storage: /var/backups/oracle

restore_test:
  target: host=scratch-db service=FREEPDB1 user=system
  password_env: SCRATCH_PASSWORD
```

SQL Server and SAP HANA write their backups themselves, into a folder that both sides see:

```yaml
source:
  engine: sqlserver                    # or hana
  host: db.example.internal
  user: backup_user
  password_env: SOURCE_PASSWORD
  server_dir: /var/opt/mssql/transfer  # what the server calls this folder
  local_dir: /mnt/sql-transfer         # what backup-guard calls it

backup:
  storage: /var/backups/sqlserver

restore_test:
  target: host=scratch-db user=sa server_dir=/var/opt/mssql/transfer local_dir=/mnt/scratch-transfer
  password_env: SCRATCH_PASSWORD
```

Every option is in [docs/configuration.md](https://github.com/adnannazir/backup-guard/blob/main/docs/configuration.md). One config is for one server; for
more servers, use one config file each.

## Commands

| Command | What it does |
| --- | --- |
| `backup-guard doctor` | Check everything before the first run. `--send-test-alert` tries the alert channels |
| `backup-guard run` | The full cycle: back up, verify, restore-test when due, copy off-site, prune, report |
| `backup-guard schedule` | Stay running and do the cycle on schedule |
| `backup-guard status` | Is everything fine? Exits 1 when it is not. Also `--json` |
| `backup-guard check` | Alert when backups are stale or failing. Run it hourly, apart from `run` |
| `backup-guard list [--remote]` | The backups here, or off-site |
| `backup-guard backup [--type physical]` | One backup now |
| `backup-guard verify [RUN] [--all] [--remote]` | Read the files again and compare checksums |
| `backup-guard restore-test [RUN] [--remote] [--wal] [--binlog]` | Restore in a scratch place and check, now |
| `backup-guard restore [RUN] -d DB --to SERVER` | Restore one database into a new one |
| `backup-guard restore-cluster [RUN] -D FOLDER` | Unpack a server copy, ready to start. `--to-time` or `--to-latest` go on to a later moment, and so do `--to-name` and `--to-lsn` (PostgreSQL) or `--to-position` (MySQL, MariaDB) |
| `backup-guard restore-server [RUN] --to SERVER` | MySQL and MariaDB: recover all databases on an empty server, with `--to-time`, `--to-position` or `--to-latest` |
| `backup-guard receive-wal`, `backup-guard receive-binlog` | Receive the log of the server all the time, for recovery to any moment. `schedule` does it by itself |
| `backup-guard push`, `backup-guard fetch [RUN] -o FOLDER` | Copy to, or bring back from, off-site storage |
| `backup-guard keygen -o FILE` | Make a key pair for encryption |
| `backup-guard encrypt [RUN] [--dry-run]` | Encrypt backups from before `backup.encryption` was set |
| `backup-guard decrypt FILE -o FILE` | Open one file of an encrypted backup by hand |
| `backup-guard prune [--dry-run] [--remote]` | Apply the retention rules |
| `backup-guard delete RUN` | Delete one backup, for example a damaged one. Not one that others build on |
| `backup-guard report`, `backup-guard metrics` | Write the HTML page, print the metrics |

Exit codes: `0` all good, `1` something failed, `2` config error, `3` another run is in progress.

## Rights for the backup user

A superuser works, but a user of its own is better. For PostgreSQL:

```sql
CREATE ROLE backup_user LOGIN PASSWORD '...';
GRANT pg_read_all_data TO backup_user;
ALTER ROLE backup_user REPLICATION;   -- only for physical backups
```

Physical backups also need a `replication` line for this user in `pg_hba.conf`. If you use row
level security, add `BYPASSRLS`: without it the backup stops with an error instead of quietly
saving only the rows this user may see.

For MySQL and MariaDB:

```sql
CREATE USER backup_user@'%' IDENTIFIED BY '...';
GRANT SELECT, SHOW VIEW, TRIGGER, EVENT ON *.* TO backup_user@'%';
```

[Copies of the whole server](https://github.com/adnannazir/backup-guard/blob/main/docs/mysql.md#copies-of-the-whole-server) and [recovery to an exact moment](https://github.com/adnannazir/backup-guard/blob/main/docs/mysql-point-in-time.md#turning-it-on) need a few more.
With less than that, MySQL would leave triggers, events or procedures out of the dump without a word.
backup-guard checks the rights before each dump and stops with an error instead.

For Oracle, the user needs the role `DATAPUMP_EXP_FULL_DATABASE` and a directory object for the files
on their way. [The statements are here](https://github.com/adnannazir/backup-guard/blob/main/docs/oracle.md#the-backup-user), and here those
for [SQL Server](https://github.com/adnannazir/backup-guard/blob/main/docs/sqlserver.md#the-backup-user) and [SAP HANA](https://github.com/adnannazir/backup-guard/blob/main/docs/hana.md#the-backup-users).

## Good to know

- **What is lost in a disaster:** for PostgreSQL with `physical.wal`, and for MySQL and
  MariaDB with `binlog`, usually less than a second. Without them, and for Oracle, SQL Server and SAP HANA,
  everything since the last backup. If you need more for these, use RMAN, or log backups made with their own tools.
- **For very large databases** there are better tools: [pgBackRest](https://pgbackrest.org),
  [Barman](https://pgbarman.org) and [WAL-G](https://github.com/wal-g/wal-g) for PostgreSQL work in
  parallel and copy only what has changed. backup-guard can still run beside them as an independent,
  tested copy.
  For MySQL, [Percona XtraBackup](https://docs.percona.com/percona-xtrabackup/) does the same.
- **Loading a large dump** takes much longer than copying files back, so take copies of the whole server
  as well. The time of the last restore test tells you how long each of them takes. Oracle is backed up
  with dumps only; for more, use RMAN.
- **MySQL and MariaDB** have [a few things to know](https://github.com/adnannazir/backup-guard/blob/main/docs/mysql.md), for example about tables that are
  not InnoDB, and FLOAT columns. There are some for
  [Oracle](https://github.com/adnannazir/backup-guard/blob/main/docs/oracle.md#good-to-know), [SQL Server](https://github.com/adnannazir/backup-guard/blob/main/docs/sqlserver.md#good-to-know) and
  [SAP HANA](https://github.com/adnannazir/backup-guard/blob/main/docs/hana.md#other-backups-of-the-same-system).
- **Passwords of database users** are left out of `globals.sql` unless you set `backup.include_role_passwords`.
  Set them again after rebuilding a server from dumps. Physical backups contain them.
- **Local backups are not encrypted** unless you set `backup.encryption`. If you do, and lose the secret key,
  nobody can read them any more. [Keep a second key elsewhere](https://github.com/adnannazir/backup-guard/blob/main/docs/encryption.md#if-the-secret-key-is-lost-the-backups-are-lost).

## Documentation

- [Configuration](https://github.com/adnannazir/backup-guard/blob/main/docs/configuration.md): every option
- [MySQL and MariaDB](https://github.com/adnannazir/backup-guard/blob/main/docs/mysql.md): versions, rights, the scratch server, limits
- [Oracle Database](https://github.com/adnannazir/backup-guard/blob/main/docs/oracle.md): versions, rights, how the files travel, limits, RMAN
- [SQL Server](https://github.com/adnannazir/backup-guard/blob/main/docs/sqlserver.md): the shared folder, rights, what a restore test proves, limits
- [SAP HANA](https://github.com/adnannazir/backup-guard/blob/main/docs/hana.md): SAP's driver, the shared folder, rights, limits
- [Incremental backups](https://github.com/adnannazir/backup-guard/blob/main/docs/incremental.md) of PostgreSQL 17 and newer
- [Encrypted backups](https://github.com/adnannazir/backup-guard/blob/main/docs/encryption.md): keys, what stays readable, older backups
- Recovery to an exact moment: [PostgreSQL](https://github.com/adnannazir/backup-guard/blob/main/docs/point-in-time.md),
  [MySQL and MariaDB](https://github.com/adnannazir/backup-guard/blob/main/docs/mysql-point-in-time.md)
- [Restoring](https://github.com/adnannazir/backup-guard/blob/main/docs/restore.md): what to do when you need a backup, with and without this tool
- [How it works](https://github.com/adnannazir/backup-guard/blob/main/docs/how-it-works.md): files, safety rules, what each test proves
- [Monitoring](https://github.com/adnannazir/backup-guard/blob/main/docs/monitoring.md): metrics and Prometheus alert rules
- [Upgrading from 0.1](https://github.com/adnannazir/backup-guard/blob/main/docs/upgrade-0.2.md)
- [Security](https://github.com/adnannazir/backup-guard/blob/main/SECURITY.md), [Contributing](https://github.com/adnannazir/backup-guard/blob/main/CONTRIBUTING.md), [Changelog](https://github.com/adnannazir/backup-guard/blob/main/CHANGELOG.md)

## Ideas for later

- Recovery to an exact moment for Oracle, SQL Server and SAP HANA

## License

MIT. See [LICENSE](https://github.com/adnannazir/backup-guard/blob/main/LICENSE).

---

Need help with PostgreSQL, MySQL or Oracle backups, performance or migrations? I'm available for freelance work:
[Upwork profile](https://www.upwork.com/freelancers/~01755c79da5f21b753).
