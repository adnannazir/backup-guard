# Upgrading from 0.1 to 0.2

Version 0.2 reads and keeps the backups made by 0.1, and a 0.1 config file still works. A few
things are stricter now, so run `pgguard doctor` after the upgrade.

1. **The scratch server must be another server.** 0.1 accepted the server being backed up. If you
   did that on purpose, set `restore_test.allow_same_server: true`.
2. **New files are private** (folders `0700`, files `0600`); 0.1 left dumps readable for every user of
   the machine. Close the old ones too: `chmod -R go= /var/backups/pg`. If another user copies the
   backups elsewhere, let that job run as the backup user, or use `remote` instead.
3. **Some `pg_dump_args` are refused**, such as `--schema-only`, `--format` and
   `--enable-row-security`, because the backup would be incomplete or unreadable.
4. **Pruning pauses in more cases**, for example after a failed restore test. The reason is in the
   output of `run` and `prune`.
5. **Damaged backups stay** until their normal time is up. 0.1 deleted them as soon as a newer good
   one existed. Remove one yourself with `pgguard delete RUN`.
6. **`pgguard run` sends an alert and exits 3** when another run is still active, and exits 1 when an
   alert could not be delivered.
7. **SQL checks for a database that is not in the backup fail.** 0.1 skipped them silently.

New limits you may want to change: a `pg_dump` is stopped after `backup.timeout` (1 day), and when
it waits for a locked table longer than `backup.lock_timeout` (10 minutes).

If you read the files yourself: the latest restore test moved from `restore-test-latest.json` to the
`state/` folder, and a run without a usable manifest now has the status `unreadable` instead of
`failed`. `status --json` keeps its keys and adds `kinds`.

Going back to 0.1 is possible for logical backups. Do not run 0.1 on a folder that holds physical
backups: it does not know them, and would count them as dumps when it deletes.
