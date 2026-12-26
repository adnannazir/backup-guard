# Security

## Reporting a problem

Please report security issues privately through GitHub's "Report a vulnerability" button on
this repository, not in a public issue.

## Secrets

- Passwords and keys are read from environment variables (or `~/.pgpass` for PostgreSQL), never from the config
  file. A password inside `restore_test.target` or `--to` is taken out before a program is started.
- They reach `pg_dump` and the others through the environment, and `mysqldump` and the others
  through a nameless temporary file, so `ps` does not show them. For Oracle, no program is started. Those programs do not get the
  SMTP, Slack or S3 secrets.
- They are masked in logs, alerts, manifests and error messages.
- Off-site copies, and with [`backup.encryption`](docs/encryption.md) the local backups too, are encrypted for
  public keys. The secret key is only needed to read them.

## Files

- Backups hold everything in your databases. Folders are created as `0700`, files as `0600`. Set
  [`backup.encryption`](docs/encryption.md), or use an encrypted disk, if someone could take the disk or copy the
  folder. The page also says what stays readable all the same.
- For Oracle, each export exists for a short time as a file on the database server, where everyone
  who may read the directory object can read it. It is deleted afterwards, also when a backup fails.
- WAL and binary logs hold every change to every row, and password hashes of accounts. They are
  protected like the backups, here and off-site.
- The HTML report, `status.json` and the metrics file are readable for every user. They contain
  names of databases, tables and servers, sizes, and error messages, but no rows.
- `globals.sql` has no password hashes unless you ask for them. For MySQL, MariaDB and Oracle, the accounts
  in it are locked then, so that nobody can sign in without a password after a restore. A physical backup always
  contains them.

## What to protect, and against whom

- **The scratch server** holds a full copy of your data during a test. Give it the same protection
  as the original.
- **Someone who can write to the storage folder or the bucket** can replace a backup. Checksums find
  damage, not a forgery: whoever changes a file can change its checksum too, and anyone who has the
  public key can encrypt. Limit who can write, and use object lock or versioning in the bucket.
- **Restoring runs code from the backup**: functions, triggers and extensions of your databases.
  Restore only backups from a place you trust, and never someone else's dump as a superuser. Commands of the `mysql` client, such as `\!` for the
  shell, are not carried out from a MySQL dump.
- **Someone who takes over the backup server** can delete local backups, and off-site ones too if
  its S3 keys allow that. See the advice on keys in
  [docs/configuration.md](docs/configuration.md#remote-optional-off-site-copies-in-s3-storage).
- `metrics.listen` has no password. Keep it on a private address.

## Containers and Kubernetes

The images run as an ordinary user and need no privileges, no Docker socket and no host access.
