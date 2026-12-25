# Security

## Reporting a problem

Please report security issues privately through GitHub's "Report a vulnerability" button on
this repository, not in a public issue.

## Secrets

- Passwords and keys are read from environment variables (or `~/.pgpass`), never from the config
  file. A password inside `restore_test.target` or `--to` is taken out before a program is started.
- They reach `pg_dump` and the others through the environment, so `ps` does not show them. Those
  programs do not get the SMTP, Slack or S3 secrets.
- They are masked in logs, alerts, manifests and error messages.
- Off-site copies are encrypted for public keys. The secret key is only needed to read them.

## Files

- Backups hold everything in your databases. Folders are created as `0700`, files as `0600`. Local
  copies are not encrypted: use an encrypted disk if someone could take it.
- The HTML report, `status.json` and the metrics file are readable for every user. They contain
  names of databases, tables and servers, sizes, and error messages, but no rows.
- `globals.sql` has no role password hashes unless you ask for them. A physical backup always
  contains them.

## What to protect, and against whom

- **The scratch server** holds a full copy of your data during a test. Give it the same protection
  as the original.
- **Someone who can write to the storage folder or the bucket** can replace a backup. Checksums find
  damage, not a forgery: whoever changes a file can change its checksum too, and anyone who has the
  public key can encrypt. Limit who can write, and use object lock or versioning in the bucket.
- **Restoring runs code from the backup**: functions, triggers and extensions of your databases.
  Restore only backups from a place you trust, and never someone else's dump as a superuser.
- **Someone who takes over the backup server** can delete local backups, and off-site ones too if
  its S3 keys allow that. See the advice on keys in
  [docs/configuration.md](docs/configuration.md#remote-optional-off-site-copies-in-s3-storage).
- `metrics.listen` has no password. Keep it on a private address.

## Containers and Kubernetes

The image runs as the `postgres` user and needs no privileges, no Docker socket and no host access.
