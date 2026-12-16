# pgbackup-guard

**PostgreSQL backups that prove they can be restored.**

[![CI](https://github.com/adnannazir/pgbackup-guard/actions/workflows/ci.yml/badge.svg)](https://github.com/adnannazir/pgbackup-guard/actions/workflows/ci.yml)
![PostgreSQL 14 to 17](https://img.shields.io/badge/PostgreSQL-14%20%7C%2015%20%7C%2016%20%7C%2017-336791)
![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

pgbackup-guard backs up your PostgreSQL databases, checks every file, **restores the newest
backup into a scratch server and checks the data**, deletes old backups safely, and tells you
by email, Slack or webhook the moment anything goes wrong.

<!-- Add a screenshot of the demo report here: ![Status report](docs/report.png) -->

## Why

- **A backup you never restored is a guess.** Files can be truncated, corrupted, or missing a
  table, and you only find out on the worst day. pgbackup-guard restores on a schedule and
  tells you how long it took.
- **Cleanup scripts delete the wrong things.** Retention here never touches your last good
  backup, and stops deleting entirely when the newest backup failed.
- **Silent failures are the dangerous ones.** If the job stops running, a separate stale check
  still alerts you.

## Try it in 60 seconds

```bash
git clone https://github.com/adnannazir/pgbackup-guard
cd pgbackup-guard/demo
docker compose up --build
```

This starts a source database with fake shop data, a scratch server for restore tests, a fake
mail inbox, and pgbackup-guard backing up every 2 minutes.

| Open | What you see |
| --- | --- |
| http://localhost:8080 | The status report: backups, sizes, restore test results |
| http://localhost:8025 | The alert inbox |

Then break a backup on purpose and watch the alert arrive:

```bash
./break-backup.sh
```

## What it does

| | |
| --- | --- |
| **Backup** | `pg_dump` in custom format for each database, plus roles from `pg_dumpall --globals-only` |
| **Exact row counts** | Tables up to 1M rows (configurable) are counted inside the same snapshot `pg_dump` uses, so the restore test can compare exact numbers |
| **Checksums** | SHA-256 for every file, and a JSON manifest per run |
| **Verify** | Re-hashes files and confirms `pg_restore` can read every dump |
| **Restore test** | Restores into a scratch server, checks all tables came back, compares row counts, runs your own SQL checks, then drops the copy |
| **Retention** | Keep N daily, weekly and monthly backups. Never deletes the newest good backup; pauses when the newest run failed |
| **Alerts** | Email (SMTP), Slack, generic JSON webhook, and healthchecks.io-style pings |
| **Stale check** | Alerts when the newest good backup is older than you allow, even if the job never ran |
| **Report** | `pgguard status` in the terminal, a static HTML page, `status.json`, and a daily summary |
| **Safety** | One run at a time (lock file), free-space check before starting, client version check, passwords only from the environment and masked in logs |

## How it works

1. `pgguard run` backs up each database into a new folder named after the start time (UTC).
2. Every file gets a checksum in `manifest.json`; the folder only gets its final name once complete.
3. When a restore test is due, the newest good backup is restored into the scratch server and checked.
4. Old backups are pruned by the retention rules.
5. Problems are sent to your alert channels; the HTML report is refreshed.

```
/var/backups/pg/
  2026-12-15T020000Z/
    manifest.json      what was backed up, sizes, checksums, verify and restore-test results
    globals.sql        roles and tablespaces
    shop.dump          one pg_dump custom-format file per database
  restore-test-latest.json
```

Every dump is a standard `pg_dump` file, so you can always restore by hand without this tool:

```bash
pg_restore -d shop_copy /var/backups/pg/2026-12-15T020000Z/shop.dump
```

## Install

**Docker** (client tools included; pick the major version of your servers or newer):

```bash
docker build --build-arg PG_MAJOR=16 -t pgbackup-guard .
docker run --rm -v ./pgguard.yml:/etc/pgguard/pgguard.yml:ro \
  -v /var/backups/pg:/var/lib/pgguard/backups -e SOURCE_PASSWORD pgbackup-guard run
```

**pip** (needs `pg_dump`, `pg_dumpall` and `pg_restore` on the PATH):

```bash
pip install git+https://github.com/adnannazir/pgbackup-guard
pgguard -c /etc/pgguard/pgguard.yml doctor
```

Run it from [cron](examples/cron), a [systemd timer](examples/systemd), a
[Kubernetes CronJob](examples/kubernetes-cronjob.yml), or as a long-running container with
`pgguard schedule`.

## Configuration

```yaml
source:
  host: db.example.internal
  user: backup_user
  password_env: SOURCE_PASSWORD   # or PGPASSWORD / ~/.pgpass; never in this file
  databases: all                  # or [shop, analytics]

backup:
  storage: /var/backups/pg
  min_free_space_gb: 20

retention:
  daily: 7
  weekly: 4
  monthly: 6

restore_test:
  target: host=scratch-db user=postgres dbname=postgres   # never production
  password_env: SCRATCH_PASSWORD
  every: 1d
  checks:
    - name: orders are fresh
      database: shop
      sql: select max(created_at) > now() - interval '24 hours' from orders

alerts:
  label: shop-prod
  email: {smtp_host: smtp.example.com, smtp_port: 587, starttls: true,
          username: alerts@example.com, password_env: SMTP_PASSWORD, to: [ops@example.com]}
  slack: {webhook_env: SLACK_WEBHOOK_URL}
  ping: {url: "https://hc-ping.com/your-uuid"}
  stale_after_hours: 26
```

Any value can read the environment with `${VAR}` or `${VAR:-default}`. See
[docs/configuration.md](docs/configuration.md) for every option.

## Commands

| Command | What it does |
| --- | --- |
| `pgguard doctor [--send-test-alert]` | Checks config, connections, tool versions, disk space and alert channels |
| `pgguard run` | Full cycle: backup, verify, restore test when due, prune, report. Use this from cron |
| `pgguard backup` | Backup and verify only |
| `pgguard verify [RUN] [--all]` | Re-check checksums and readability |
| `pgguard restore-test [RUN]` | Restore and check a backup now |
| `pgguard prune [--dry-run]` | Apply retention |
| `pgguard status [--json]` | Health and backup list; exits 1 when something needs attention |
| `pgguard check` | Alert if backups are stale or failing (run it hourly) |
| `pgguard report [-o FILE] [--send]` | Write the HTML report and/or send a summary |
| `pgguard schedule` | Run forever: cycle every `schedule.backup_every`, health check every 15 minutes |

Exit codes: `0` all good, `1` something failed, `2` config error, `3` another run is in progress.

## Permissions for the backup user

A superuser works, but a dedicated role is better:

```sql
CREATE ROLE backup_user LOGIN PASSWORD '...';
GRANT pg_read_all_data TO backup_user;   -- PostgreSQL 14+
```

Role passwords are left out of `globals.sql` (`--no-role-passwords`), so a non-superuser can
back up roles. Set them again after a full rebuild.

## When to use something else

pgbackup-guard makes logical backups (`pg_dump`). For very large databases, or when you need
point-in-time recovery to any second, use physical backups with WAL archiving:
[pgBackRest](https://pgbackrest.org), [Barman](https://pgbarman.org) or
[WAL-G](https://github.com/wal-g/wal-g). Many teams run both: physical backups for fast
recovery, and pgbackup-guard for proof that the data restores and for easy per-database copies.

## Roadmap

- Physical backups with `pg_basebackup` and `pg_verifybackup`
- S3-compatible storage (AWS S3, MinIO, Backblaze B2)
- Encryption before files leave the server
- Prometheus metrics

## Development

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
pytest                                  # unit tests
PGGUARD_TEST_DSN="host=127.0.0.1 user=postgres password=postgres" pytest   # plus integration tests
ruff check . && ruff format --check .
```

## License

MIT. See [LICENSE](LICENSE).

---

Need help with PostgreSQL backups, performance or migrations? I'm available for freelance work:
[Upwork profile](https://www.upwork.com/freelancers/~01755c79da5f21b753).
