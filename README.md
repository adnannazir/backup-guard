# backup-guard

**PostgreSQL backups that prove they can be restored.**

[![CI](https://github.com/adnannazir/backup-guard/actions/workflows/ci.yml/badge.svg)](https://github.com/adnannazir/backup-guard/actions/workflows/ci.yml)
![PostgreSQL 14 to 19](https://img.shields.io/badge/PostgreSQL-14%20to%2019-336791)
![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

backup-guard backs up your PostgreSQL server, **restores the newest backup in a scratch
place and checks the data**, copies it encrypted to S3 storage, deletes old backups safely, and
tells you the moment anything goes wrong.

![Status report of the demo: healthy, restore tests passed, encrypted off-site copies](docs/report.png)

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

To see encrypted off-site copies as well, start it with a local S3 server:

```bash
docker compose -f docker-compose.yml -f docker-compose.offsite.yml up --build
```

## What it does

| | |
| --- | --- |
| **Database dumps** | `pg_dump` in custom format for each database, plus roles from `pg_dumpall` |
| **Whole-cluster copies** | `pg_basebackup` with the WAL it needs, for fast recovery of everything at once |
| **Verify** | SHA-256 of every file; `pg_restore` must read each dump; every file of a cluster copy must match PostgreSQL's own `backup_manifest`. Kept backups are read again every week |
| **Restore test** | Dumps are restored into a scratch server: every table, exact row counts taken in the same snapshot as the dump, indexes, constraints, functions, and your own SQL checks. Cluster copies are started in isolation, opened, and checked page by page |
| **Off-site copy** | Any S3-compatible storage. Encrypted before it leaves with a public key, so the secret key does not have to be on the backup server. The off-site copy can be restore-tested too |
| **Retention** | Daily, weekly and monthly, separately for dumps, cluster copies and off-site copies |
| **Restore** | One command for a database or a cluster, always into something new. It never overwrites |
| **Alerts** | Email, Slack, JSON webhook, healthchecks.io-style ping |
| **Monitoring** | Terminal status, HTML page, JSON, Prometheus metrics |

Nothing is locked in: the files are ordinary `pg_dump` archives, `pg_basebackup` tar files and
[age](https://age-encryption.org) files, so you can
[restore by hand](docs/restore.md#without-backup-guard) without this tool.

## Install

**Docker.** The image holds the PostgreSQL programs. Choose the major version of your server:

```bash
docker build --build-arg PG_MAJOR=17 -t backup-guard .
docker run --rm -v ./backup-guard.yml:/etc/backup-guard/backup-guard.yml:ro \
  -v backup-guard-backups:/var/lib/backup-guard/backups \
  -e SOURCE_PASSWORD -e SCRATCH_PASSWORD backup-guard run
```

**pip.** Needs the PostgreSQL client programs on the PATH:

```bash
pip install "backup-guard[all] @ git+https://github.com/adnannazir/backup-guard"
backup-guard -c /etc/backup-guard/backup-guard.yml doctor
```

Leave out `[all]` if you need neither S3 nor encryption. Run it as an ordinary user such as
`postgres`, not as root.

`backup-guard doctor` checks the config, connections, rights, versions, disk and alert channels before
the first real run. Then start `backup-guard run` from [cron](examples/cron), a
[systemd timer](examples/systemd) or a [Kubernetes CronJob](examples/kubernetes-cronjob.yml), or
keep `backup-guard schedule` running in a container.

## Configuration

```yaml
source:
  host: db.example.internal
  user: backup_user
  password_env: SOURCE_PASSWORD     # name of a variable; passwords never go in this file
  databases: all                    # or [shop, analytics]

backup:
  storage: /var/backups/pg
  min_free_space_gb: 20

retention: {daily: 7, weekly: 4, monthly: 6}

restore_test:
  target: host=scratch-db user=postgres dbname=postgres   # another server, never production
  password_env: SCRATCH_PASSWORD
  every: 1d
  checks:
    - name: orders are fresh
      database: shop
      sql: select max(created_at) > now() - interval '24 hours' from orders

physical:                           # optional: copies of the whole cluster
  every: 1w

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

Every option is in [docs/configuration.md](docs/configuration.md).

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
| `backup-guard restore-test [RUN] [--remote]` | Restore in a scratch place and check, now |
| `backup-guard restore [RUN] -d DB --to CONNINFO` | Restore one database into a new one |
| `backup-guard restore-cluster [RUN] -D FOLDER` | Unpack a cluster copy, ready to start |
| `backup-guard push`, `backup-guard fetch [RUN] -o FOLDER` | Copy to, or bring back from, off-site storage |
| `backup-guard keygen -o FILE` | Make a key pair for encryption |
| `backup-guard prune [--dry-run] [--remote]` | Apply the retention rules |
| `backup-guard delete RUN` | Delete one backup, for example a damaged one |
| `backup-guard report`, `backup-guard metrics` | Write the HTML page, print the metrics |

Exit codes: `0` all good, `1` something failed, `2` config error, `3` another run is in progress.

## Rights for the backup user

A superuser works, but a role of its own is better:

```sql
CREATE ROLE backup_user LOGIN PASSWORD '...';
GRANT pg_read_all_data TO backup_user;
ALTER ROLE backup_user REPLICATION;   -- only for physical backups
```

Physical backups also need a `replication` line for this user in `pg_hba.conf`. If you use row
level security, add `BYPASSRLS`: without it the backup stops with an error instead of quietly
saving only the rows this user may see.

## Good to know

- **What is lost in a disaster:** everything since the last backup. There is no WAL archiving, so
  you cannot recover to a chosen minute. If you need that, use
  [pgBackRest](https://pgbackrest.org), [Barman](https://pgbarman.org) or
  [WAL-G](https://github.com/wal-g/wal-g), which are also the better choice for very large
  databases. backup-guard can still run beside them as an independent, tested copy.
- **Role passwords** are left out of `globals.sql` unless you set `backup.include_role_passwords`.
  Set them again after rebuilding a server from dumps. Physical backups contain them.
- **Local backups are not encrypted**, only the off-site copies. Protect the storage folder and
  its disk.

## Documentation

- [Configuration](docs/configuration.md): every option
- [Restoring](docs/restore.md): what to do when you need a backup, with and without this tool
- [How it works](docs/how-it-works.md): files, safety rules, what each test proves
- [Monitoring](docs/monitoring.md): metrics and Prometheus alert rules
- [Upgrading from 0.1](docs/upgrade-0.2.md)
- [Security](SECURITY.md), [Contributing](CONTRIBUTING.md), [Changelog](CHANGELOG.md)

## Roadmap

- WAL archiving and point-in-time recovery
- Incremental physical backups (PostgreSQL 17 and newer)
- Encryption of the local copies

## License

MIT. See [LICENSE](LICENSE).

---

Need help with PostgreSQL backups, performance or migrations? I'm available for freelance work:
[Upwork profile](https://www.upwork.com/freelancers/~01755c79da5f21b753).
