# Changelog

## 0.1.0 (unreleased)

First release.

- Logical backups with `pg_dump` (custom format) and `pg_dumpall --globals-only`
- Exact row counts taken in the same snapshot as the dump
- SHA-256 checksums and a JSON manifest per run; `verify` command
- Restore tests into a scratch server with table, row-count and custom SQL checks
- Retention (daily, weekly, monthly, keep-last) that never deletes the newest good backup
- Alerts by email, Slack, webhook and healthchecks.io-style ping; stale-backup check
- Terminal status, HTML report, `status.json`, daily summary
- `doctor`, `schedule`, Docker image, one-command demo
