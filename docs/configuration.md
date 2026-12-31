# Configuration

backup-guard reads one YAML file. The default path is `backup-guard.yml` in the current folder;
change it with `-c PATH` or the `BACKUP_GUARD_CONFIG` environment variable. Unknown keys are an error,
so a typo is caught by `backup-guard doctor` instead of being ignored.

**Secrets never go in this file.** Every password is read from an environment variable that you
name (`password_env`), or from the usual places: `PGPASSWORD` or `~/.pgpass` for PostgreSQL,
`MYSQL_PWD` for MySQL and MariaDB, `ORACLE_PWD` for Oracle, `MSSQL_PWD` for SQL Server and `HANA_PWD` for SAP HANA. Any string value may also use
`${VAR}` or `${VAR:-default}`.

Durations use `s`, `m`, `h`, `d`, `w` and can be combined: `30m`, `1h30m`, `1d`, `1w`.

Working examples: [the demo](../demo/backup-guard.demo.yml),
[the demo with off-site copies](../demo/backup-guard.demo-offsite.yml) and
[the demo for MySQL](../demo/backup-guard.demo-mysql.yml).

## `source`: the server to back up

| Key | Default | Meaning |
| --- | --- | --- |
| `engine` | `postgresql` | `postgresql`, `mysql`, `mariadb`, `oracle`, `sqlserver` or `hana` |
| `host` | `localhost` | Host name; or the socket folder for PostgreSQL, the socket file for MySQL and MariaDB |
| `port` | `5432`, `3306`, `1521`, `1433` or `30013` | For SAP HANA, the port of the system database |
| `service` | none | Oracle, required: the service name of the pluggable database, such as `APPPDB` |
| `user` | `postgres`, `root`, `system`, `sa` or `SYSTEM` | See "Rights for the backup user" in the README |
| `password_env` | none | Name of the variable that holds the password |
| `sslmode` | none | `disable`, `prefer`, `require`, `verify-ca` or `verify-full`, with the same meaning for all engines. For SQL Server and SAP HANA, none means `require` |
| `ssl_ca` | none | Certificate file of the authority to check the server's certificate with |
| `maintenance_db` | `postgres` | PostgreSQL: database used to list the others |
| `directory` | `DATA_PUMP_DIR` | Oracle: the directory object that exports pass through. See [Oracle Database](oracle.md#the-way-of-the-files) |
| `server_dir` | none | SQL Server and SAP HANA, required: folder for backup files, as the server sees it. See [SQL Server](sqlserver.md#the-shared-folder) and [SAP HANA](hana.md#the-shared-folder) |
| `local_dir` | `server_dir` | The same folder, as backup-guard sees it |
| `tenant_user`, `tenant_password_env` | `user`, `password_env` | SAP HANA: the user in the tenants. See [SAP HANA](hana.md#the-backup-users) |
| `databases` | `all` | `all`, or a list of names. For Oracle, these are schemas; for SAP HANA, tenants |
| `exclude` | `[template0, template1]` | Skipped when `databases` is `all`. The system databases and schemas of the others are always skipped |

`host` and `port` (for Oracle, also `service`) tell the backups of different servers apart when they share a folder or a
bucket. If you change them, the older backups are kept as those of another server and no longer
pruned. Delete them with `backup-guard delete` when you are ready.

A standby works as a source, for dumps and for physical backups.

## `logical`

`true` by default. Set it to `false` to take physical backups only.

## `backup` (required)

| Key | Default | Meaning |
| --- | --- | --- |
| `storage` | required | Folder that holds one sub-folder per run |
| `min_free_space_gb` | `1.0` | The run fails early if less space is free |
| `require_mount` | none | Refuse to run when this folder is not a mounted file system, so an unmounted disk does not fill the system disk |
| `compress` | `6` | `0` to `9` for gzip, or with `pg_dump` 16 and newer a method such as `zstd:3` or `lz4` |
| `include_globals` | `true` | Also save users, roles and their rights in `globals.sql` |
| `include_role_passwords` | `false` | Put password hashes in `globals.sql`. Needs a superuser for PostgreSQL. Not possible for Oracle 23 and newer. For SQL Server, those of logins. No effect for SAP HANA, whose backups hold them |
| `count_rows_max` | `1000000` | Tables at or below this estimated size are counted on the server. For PostgreSQL, restore tests compare exactly these. For the others, all rows are counted in the dump itself, and this is a check that the dump has what the server has. `0` turns it off |
| `reverify_every` | `7d` | `run` reads each kept backup again this often. `null` turns it off |
| `timeout` | `1d` | A dump that runs longer is stopped, and the backup fails |
| `lock_timeout` | `10m` | How long to wait for a table that someone else has locked. Not used for Oracle, whose exports do not wait for locks. For SQL Server and SAP HANA: how long to wait for another backup |
| `mysqldump_args` | `[]` | Extra arguments for every `mysqldump` or `mariadb-dump`, e.g. `["--ignore-table=audit_log"]`. Only arguments that cannot spoil the backup are accepted; the error message lists them |
| `block_ddl` | `false` | MySQL and MariaDB: `CREATE`, `ALTER` and `DROP` wait on the whole server while a database is dumped. See [MySQL and MariaDB](mysql.md#changes-to-tables-during-a-dump) |
| `encryption` | none | Encrypt the backups on this disk too. See the next table and [Encrypted backups](encryption.md) |
| `pg_dump_args` | `[]` | Extra arguments for every `pg_dump`, e.g. `["--exclude-table-data=audit.*"]`. Arguments that would leave out all data or change the format are refused |

`backup.encryption` needs the `encryption` extra, which is part of `backup-guard[all]`. **Without the secret key,
nobody can read the backups.** [Read this first](encryption.md#if-the-secret-key-is-lost-the-backups-are-lost).

| Key | Default | Meaning |
| --- | --- | --- |
| `recipients` | none | Public keys: `age1...`, `ssh-ed25519 ...` or `ssh-rsa ...`. Any of the matching secret keys opens the backups, so name two |
| `recipients_file` | none | More public keys, one per line |
| `identity_file` | none | File with the secret key. Not needed to make backups, but for [restore tests](encryption.md#with-or-without-the-secret-key-on-the-backup-server). Without it, these have to be turned off |
| `work_dir` | in the storage folder | Files are written here until they are encrypted. A RAM disk or an encrypted disk keeps them off the backup disk |

## `physical` (optional): copies of the whole server

For PostgreSQL with `pg_basebackup`, for [MySQL and MariaDB](mysql.md#copies-of-the-whole-server) with their
own ways. Not for Oracle, and not for SQL Server and SAP HANA, whose backups always are copies of this kind.

Leave the section out to take none. `physical: {}` turns it on with the defaults.

| Key | Default | Meaning |
| --- | --- | --- |
| `every` | `1w` | `run` takes one when the last good one is this old |
| `full_every` | always | PostgreSQL 17 or newer: copy everything only this often, and in between [only what has changed](incremental.md) |
| `compress` | `6` | gzip level, `0` for none |
| `checkpoint` | `spread` | PostgreSQL only. `fast` starts at once, with a burst of writes on the server |
| `max_rate` | none | Limit per second, e.g. `50M`. Not for MariaDB |
| `timeout` | `2d` | Stop a copy that runs longer |
| `retention` | `{keep_last: 2, daily: 0, weekly: 4, monthly: 0}` | Same keys as `retention` below |
| `restore_test` | on | See the next table |
| `wal` | off | PostgreSQL only: also receive all WAL. See the table after the next one |
| `empty_tables` | `[]` | MySQL only: tables that are not InnoDB, like `[shop.cache, "old.*"]`, and may come back without their rows. Any other such table makes the backup fail |

For PostgreSQL, the user needs the `REPLICATION` attribute, a `replication` line in `pg_hba.conf`, and two free
`max_wal_senders`.

`physical.restore_test`:

| Key | Default | Meaning |
| --- | --- | --- |
| `enabled` | `true` | Needs the server programs of the same major version on this machine |
| `every` | `1w` | |
| `work_dir` | the storage folder | Where the copy is unpacked, and where MySQL and MariaDB are copied to at first. Needs room for the uncompressed server, and for twice as much with `full_every` |
| `bin_dir` | found by itself | Folder with `postgres`, `pg_ctl`, `pg_verifybackup`, `pg_checksums`, `pg_controldata`, `pg_waldump` and, with `full_every`, `pg_combinebackup`; or with `mysqld`; or with `mariadbd` and `mariadb-backup` |
| `start_timeout` | `30m` | Time allowed for the copy to open, with the WAL that it replays |
| `timeout` | `1d` | Limit for each checking program, or for checking all tables of MySQL or MariaDB |
| `checks` | `[]` | SQL checks, as below |

`physical.wal` receives the WAL all the time, so you can
[recover to an exact moment](point-in-time.md). `wal: {}` turns it on with the defaults.

| Key | Default | Meaning |
| --- | --- | --- |
| `slot` | `backup_guard` | Name of the replication slot. It is created when it is not there. Two backup-guards for one server need two names |
| `compress` | `1` | gzip level, `1` to `9` |
| `max_lag` | `15m` | A problem is reported when what has been received is older |
| `offsite_every` | `5m` | With `remote`: how often the unfinished WAL file is copied. Finished ones are copied at once |
| `restore_test_every` | `1w` | How often `run` recovers a copy to an exact moment and compares the data. `null` turns it off, and so does `physical.restore_test.enabled: false` |

## `binlog` (optional): the binary log of MySQL and MariaDB

Receives the binary log all the time, so you can
[recover to an exact moment](mysql-point-in-time.md). `binlog: {}` turns it on with the defaults.

| Key | Default | Meaning |
| --- | --- | --- |
| `server_id` | made up, and kept | Our number among the replicas of the server. Set it only if you assign these numbers yourself; each has to be different |
| `compress` | `1` | gzip level, `1` to `9` |
| `max_lag` | `15m` | A problem is reported when what has been received is older |
| `offsite_every` | `5m` | With `remote`: how often what is new is copied |
| `restore_test_every` | `1w` | How often `run` recovers everything to an exact moment on the scratch server and compares the data. `null` turns it off, and so does a missing `restore_test` |

## `retention`

A backup is kept if it is one of the newest `keep_last` good ones, or the newest good one of one of
the last `daily` days, `weekly` ISO weeks or `monthly` months (UTC) that have a backup.
[How it works](how-it-works.md#when-something-is-deleted-and-when-not) lists the safety rules that
no setting changes.

| Key | Default |
| --- | --- |
| `keep_last` | `1` |
| `daily` | `7` |
| `weekly` | `4` |
| `monthly` | `6` |

## `restore_test` (optional): for dumps

| Key | Default | Meaning |
| --- | --- | --- |
| `enabled` | `true` | |
| `target` | required | Connection string of a **scratch** server of the same kind, not older than the source, such as `host=scratch-db user=root`. For MySQL and MariaDB the keys are `host`, `port`, `user`, `password`, `sslmode` and `ssl_ca`, or write `mysql://user@host:port`. For Oracle, `service` is needed and `directory` possible, or write `oracle://user@host:port/service`. Databases named `backup_guard_rt_*` are created and dropped there |
| `password_env` | none | Variable holding the scratch server's password |
| `every` | `1d` | How often `run` tests the newest backup. After a failure it tests again in the next run |
| `row_count_tolerance` | `0.25` | Allowed difference for tables that were not counted exactly |
| `row_count_min_rows` | `100` | Smaller tables are not compared by estimate |
| `exact_count_max_rows` | `5000000` | Larger tables are not counted after the restore, unless they were counted at backup time |
| `keep_on_failure` | `false` | Keep the scratch database after a failed test, to look at it. It holds real data |
| `timeout` | `1d` | Stop loading a dump after this long |
| `allow_same_server` | `false` | Allow `target` to be the server being backed up |
| `checks` | `[]` | SQL checks, see below |

The scratch server needs the extensions that your databases use, and a user who may create
databases (an administrator [for MySQL and MariaDB](mysql.md#the-scratch-server); for [Oracle](oracle.md#the-scratch-server), [SQL Server](sqlserver.md#the-restore-test) and [SAP HANA](hana.md#the-restore-test), see there). It holds a full copy of your data during the test, so protect it like the original.

Each check runs in the restored copy of `database`. It passes when the first column of the first
row is true.

```yaml
checks:
  - name: every order has items
    database: shop
    sql: select not exists (select 1 from orders o where not exists
           (select 1 from order_items i where i.order_id = o.id))
```

## `remote` (optional): off-site copies in S3 storage

Needs the `s3` extra, and `encryption` for encrypted copies. `backup-guard[all]` has both.

| Key | Default | Meaning |
| --- | --- | --- |
| `bucket` | required | Must exist already |
| `prefix` | `backup-guard` | Folder in the bucket |
| `endpoint_url` | AWS | For other services, e.g. `https://s3.example.com` |
| `region` | none | |
| `access_key_env`, `secret_key_env`, `session_token_env` | none | Names of the variables with the keys. Without them, boto3 looks in its usual places, such as an instance role |
| `path_style` | `false` | Most self-hosted servers need `true` |
| `ca_bundle` | none | Certificate file for a private certificate authority |
| `storage_class` | none | E.g. `STANDARD_IA`. Classes that must be thawed first, such as `GLACIER`, cannot be fetched or tested directly |
| `sse`, `sse_kms_key_id` | none | Encryption by the storage service: `AES256` or `aws:kms` |
| `checksums` | `true` | Send a SHA-256 with each part, so the service checks what it receives. Turn off if it refuses them |
| `encryption` | same as `backup.encryption` | See the next table |
| `prune` | `true` | `false` never deletes off-site. Use it with keys that may not delete |
| `retention` | same as `retention` | For off-site dumps |
| `physical_retention` | same as `physical.retention` | For off-site physical backups |
| `restore_test_every` | none | Fetch the newest off-site copy this often and restore-test that |

`remote.encryption`:

| Key | Meaning |
| --- | --- |
| `recipients` | Public keys, any of whose secret keys can read the copies: `age1...`, `ssh-ed25519 ...` or `ssh-rsa ...` |
| `recipients_file` | More public keys, one per line |
| `identity_file` | The secret key. Only needed for `fetch` and `restore_test_every`. Leave it out if you can: then this machine can write copies but not read them |

This is for encryption off-site only. When the local backups are [encrypted](encryption.md) too, leave it out: the
same keys are used, and files that are encrypted already go off-site as they are.

Make a key pair with `backup-guard keygen -o secret.key`. **Keep the secret key in two safe places away
from this machine and the bucket. Without it the copies are lost.**

File names, sizes and dates stay readable in the bucket, and file names contain database names.

Against someone who takes over the backup server, use keys that may only write and list, set
`prune: false`, and let the bucket keep old versions or lock objects for a time.

Encryption writes one file at a time to the storage folder before uploading, so keep room for a
second copy of your largest file.

## `alerts`

Alerts go out when something fails. With `notify_on_success: true` they also go out on success.

| Key | Default | Meaning |
| --- | --- | --- |
| `label` | `""` | Added to every alert, the report and the metrics, e.g. `shop-prod` |
| `notify_on_success` | `false` | |
| `stale_after_hours` | `26` | A problem is reported if the newest good dump, or its off-site copy, is older |
| `email` | none | `smtp_host`, `smtp_port` (25), `starttls`, `ssl`, `username`, `password_env`, `sender`, `to` (list) |
| `slack` | none | `webhook_env`, or `webhook_url` |
| `webhook` | none | `url`, `headers`. Receives a JSON body with the event |
| `ping` | none | `url` of a healthchecks.io-style check. Called after every backup and cycle: a GET after success, a POST to `url/fail` after failure |

Test every channel with `backup-guard doctor --send-test-alert`.

## `schedule`

| Key | Default | Meaning |
| --- | --- | --- |
| `at` | none | `schedule` starts the cycle at this time of day, e.g. `"02:15"`. Keep the quotes |
| `timezone` | `UTC` | For `at`, e.g. `Europe/Berlin` |
| `backup_every` | `1d` | Time between cycles when `at` is not set |
| `report_path` | none | Write the HTML report here after every cycle and check (`status.json` goes next to it). These two files are readable for every user, so a web server can show them |

## `metrics`

| Key | Default | Meaning |
| --- | --- | --- |
| `textfile` | none | Write Prometheus metrics to this file, ending in `.prom`, for node_exporter |
| `listen` | none | `host:port` for `/metrics` and `/healthz` while `backup-guard schedule` runs, e.g. `127.0.0.1:9748` |

See [Monitoring](monitoring.md).
