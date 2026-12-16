# Security

## Reporting a problem

Please report security issues privately through GitHub's "Report a vulnerability" button on
this repository, not in a public issue.

## How pgbackup-guard handles secrets

- Passwords are read from environment variables (or `~/.pgpass`), never from the config file.
- They are passed to `pg_dump` and friends through the environment, so they don't appear in
  `ps` output, and they are masked in logs.
- `globals.sql` is written with `--no-role-passwords`, so backups don't contain role password hashes.
- Backup files contain your data. Protect the storage folder (`chmod 700`, owner = backup user)
  and copy it off the server. Encryption at rest is on the roadmap.
- The restore-test target must be a scratch server. pgbackup-guard creates and drops databases
  named `pgguard_rt_*` there.
