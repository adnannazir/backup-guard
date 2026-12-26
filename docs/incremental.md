# PostgreSQL: incremental backups

A physical backup copies the whole server, even when little has changed since yesterday. PostgreSQL 17
and newer can copy only the blocks that have changed since the last backup. That makes a backup every
day, or every hour, cheap.

On our test machine, with a database of 1.5 GB and 20,000 small transactions all over it before each
incremental backup:

| | Full | Incremental |
| --- | --- | --- |
| Time to take it | 18 s | 5 s |
| Size | 84 MB | 24 MB |
| Unpack, ready to start | 6 s | 12 to 15 s, with the three it builds on |

The more is changed between two backups, and the more it is spread over the tables, the smaller the
difference.

## Turning it on

On the server, once. No restart is needed:

```sql
ALTER SYSTEM SET summarize_wal = on;
SELECT pg_reload_conf();
```

In the config, how often to copy everything:

```yaml
physical:
  every: 1d
  full_every: 1w
```

That is a full backup every week, and an incremental one on each of the other days. `backup-guard doctor`
says whether the server is ready.

`pg_combinebackup` has to be there to put the backups together, from the same major version as the
server. It comes with the client programs of PostgreSQL, so the Docker images have it: take the one
for your version, such as `postgres-17`.

## A chain

Each incremental backup builds on the one before it, back to the last full one. All of them are needed
to restore the last one, so backup-guard treats them as one thing:

- **Restore tests put the whole chain together**, start the result and check every page. A test of the
  newest backup is a test of all it builds on.
- **Nothing that is needed is deleted.** A backup stays as long as one that you keep builds on it.
- **One bad link counts for all.** When a backup is damaged or missing, those that build on it are not good
  either. This is reported, and the next backup is a full one.
- **Off-site**, `push` copies what a backup builds on before the backup itself, and `fetch` brings all of
  it back.

A shorter `full_every` means fewer files to depend on and a faster restore, and takes more space.

## When a full backup is made anyway

A full backup is always right, so backup-guard makes one whenever there is any doubt. The message of the
backup says why. `status` and `list` show incremental backups as `changes`.

- The last full one is older than `full_every`.
- The last backup, or one that it builds on, is damaged, incomplete, or has failed a restore test or a
  recovery test.
- The server cannot say what has changed. It forgets after `wal_summary_keep_time`, which is ten days unless
  you change it, so that has to be longer than `every`. A replica also refuses when hardly anything has
  happened since the last backup.
- `summarize_wal` is off, or the server is older than 17.
- Data checksums were turned on or off, or it is another server, or another major version.

After a failover to a replica, incremental backups go on, if `summarize_wal` was on there as well.

## Restoring

It works like any other [physical backup](restore.md#the-whole-server-from-a-physical-backup), and so does
[recovery to an exact moment](point-in-time.md):

```bash
backup-guard restore-cluster -D /var/lib/postgresql/17/restored
```

The backups are unpacked and compared with their checksums, one after the other, and
`pg_combinebackup` writes the result. This needs room for about twice the server for as long as it
takes, next to the new folder or in the one that you give with `--work-dir`. A restore test needs the
same in `physical.restore_test.work_dir`.

## Retention

With incremental backups, the weekly and monthly places go to full ones if there are any, so a kept week
is one backup and not seven. The default for physical backups keeps the two newest, with all they build
on, and one from each of the last four weeks.
