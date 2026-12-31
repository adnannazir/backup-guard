# Restoring

This page shows PostgreSQL. The commands are the same for the others; what is different there is in
[MySQL and MariaDB](mysql.md#restoring), [Oracle Database](oracle.md#restoring),
[SQL Server](sqlserver.md#restoring) and [SAP HANA](hana.md#restoring).

Practise this once before you need it. Every command here creates something new: a database that
does not exist yet, or a cluster in an empty folder. Nothing that exists is changed.

First see what you have:

```bash
backup-guard list              # on this machine
backup-guard list --remote     # off-site
```

A backup is named after its start in UTC, for example `2026-12-15T020000Z`. Commands take the
newest good one when you leave the name out.

## One database, or a few rows

```bash
export PGPW=...
backup-guard restore 2026-12-15T020000Z -d shop \
  --to "host=db.example.internal user=postgres" --password-env PGPW --as shop_restored --jobs 4
```

This checks the file, creates `shop_restored` with the original encoding and locale, restores, and
compares tables, row counts, indexes and constraints with what the source had.

- **You only need some rows:** copy them from `shop_restored` into the live database, then drop it.
- **You want to replace the live database:** stop the application, then swap the names:

  ```sql
  ALTER DATABASE shop RENAME TO shop_broken;
  ALTER DATABASE shop_restored RENAME TO shop;
  ```

- **Errors about missing roles:** on a new server, create the roles first with
  `psql -f globals.sql`, or add `--no-owner` to give everything to the connecting user.

## The whole server from a physical backup

This is about PostgreSQL. For MySQL and MariaDB, see [Restoring a copy](mysql.md#restoring-a-copy).

Fastest when everything is lost. You need the same major version of PostgreSQL and the same kind
of machine (CPU architecture, and an operating system with the same locales).

```bash
backup-guard restore-cluster -D /var/lib/postgresql/17/restored
```

Every file is compared with PostgreSQL's `backup_manifest`, then `pg_verifybackup` reads the WAL.
If the cluster has extra tablespaces, the command names them and asks for a new folder for each:
`--tablespace 16385=/mnt/fast/restored`.

An [incremental backup](incremental.md) is put together with those it builds on. That needs room for
about twice the server next to the new folder, or in another one that you choose with `--work-dir`.

Before you start it:

1. If the original server may still be running, set `archive_mode = off`, and check
   `archive_command` and logical replication subscriptions. Two servers with the same settings can
   spoil each other's WAL archive or take each other's replication slots.
2. On Debian and Ubuntu, `postgresql.conf` and `pg_hba.conf` live in `/etc/postgresql`, not in the
   data directory, so they are not in the backup. Keep a copy of them elsewhere.
3. The files belong to the user who ran the command. PostgreSQL has to run as that user, or change
   the owner with `chown -R`.

Then `pg_ctl -D /var/lib/postgresql/17/restored start`. The server comes up as it was when the
backup ended. With `physical.wal`, you can go on from there [to any later
moment](point-in-time.md#going-back), for example with `--to-latest`.

## The whole server from dumps

Works across major versions and machines, and is how you move to a newer PostgreSQL.

```bash
initdb ...                                   # or your distribution's way
psql -d postgres -f globals.sql              # roles and tablespaces
backup-guard restore -d shop --to "host=/var/run/postgresql user=postgres" --jobs 4
```

Repeat the last line for each database. `globals.sql` has no role passwords unless you set
`backup.include_role_passwords`; set them again with `ALTER ROLE ... PASSWORD`.

## The backup server is gone too

You need three things: access to the bucket, the secret key, and this tool on any machine.

```bash
pip install "backup-guard[all] @ https://github.com/adnannazir/backup-guard/releases/download/v0.11.0/backup_guard-0.11.0-py3-none-any.whl"
```

```yaml
# recovery.yml
backup: {storage: /tmp/unused}
remote:
  bucket: my-backups
  prefix: shop-prod
  region: eu-central-1
  access_key_env: S3_KEY
  secret_key_env: S3_SECRET
source: {host: db.example.internal}   # as it was, so its backups are recognised
```

```bash
backup-guard -c recovery.yml list --remote
backup-guard -c recovery.yml fetch -o /srv/recovery --identity secret.key
backup-guard restore --from /srv/recovery/2026-12-15T020000Z -d shop --to "host=newdb user=postgres"
```

If `list --remote` is empty because the server's address in `source` differs from the original,
`fetch RUN` with a name you see in the bucket works for every server.

**Test this now**, with the secret key taken from where you really keep it.

## Without backup-guard

The files are in standard formats. Decrypt [encrypted ones](encryption.md) first, with the `age` program or
`backup-guard decrypt`.

```bash
age --decrypt -i secret.key -o shop.dump shop.dump.age      # if the name ends with .age
createdb shop_restored
pg_restore -d shop_restored --jobs 4 shop.dump
```

```bash
mkdir -m 700 data && tar -xzf base.tar.gz -C data && tar -xzf pg_wal.tar.gz -C data/pg_wal
cp backup_manifest data/ && pg_verifybackup data
pg_ctl -D data start
```

If there are more archives such as `16385.tar.gz`, they are tablespaces. Unpack each into a new
folder and write that folder into `data/tablespace_map` **before** the first start. The file names
the original folders, and PostgreSQL would use those.

If `manifest.json` has a line `incremental_of`, the backup holds only what has changed since that one.
Unpack that one too, and so on until the one without this line. Then put them together, the full one
first. `pg_combinebackup` has to be of the same major version as the server was:

```bash
for run in 2026-12-13T020000Z 2026-12-14T020000Z 2026-12-15T020000Z; do
  mkdir -m 700 "part-$run" && tar -xzf "$run/base.tar.gz" -C "part-$run"
  tar -xzf "$run/pg_wal.tar.gz" -C "part-$run/pg_wal" && cp "$run/backup_manifest" "part-$run/"
done
pg_combinebackup part-* -o data && pg_verifybackup data
```
