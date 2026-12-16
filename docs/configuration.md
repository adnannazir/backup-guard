# Configuration

pgbackup-guard reads one YAML file. The default path is `pgguard.yml` in the current folder;
change it with `-c PATH` or the `PGGUARD_CONFIG` environment variable. Unknown keys are an error,
so a typo is caught by `pgguard doctor` instead of being ignored.

**Secrets never go in this file.** Every password is read from an environment variable that you
name (`password_env`), or by libpq from `PGPASSWORD` / `~/.pgpass`. Any string value may also use
`${VAR}` or `${VAR:-default}`.

Durations (`every`, `backup_every`) use `s`, `m`, `h`, `d`, `w` and can be combined: `30m`,
`1h30m`, `1d`, `1w`.

## `source`: the server to back up

| Key | Default | Meaning |
| --- | --- | --- |
| `host` | `localhost` | Host name or socket folder |
| `port` | `5432` | |
| `user` | `postgres` | Needs `pg_read_all_data` (PG14+) or superuser, see the README |
| `password_env` | none | Name of the variable that holds the password |
| `sslmode` | none | Passed to libpq, e.g. `require`, `verify-full` |
| `maintenance_db` | `postgres` | Database used to list the others |
| `databases` | `all` | `all`, or a list of names |
| `exclude` | `[template0, template1]` | Skipped when `databases: all` |

## `backup` (required)

| Key | Default | Meaning |
| --- | --- | --- |
| `storage` | required | Folder that holds one sub-folder per run |
| `min_free_space_gb` | `1.0` | The run fails early if less space is free |
| `compress` | `6` | `pg_dump` compression level, 0 to 9 |
| `include_globals` | `true` | Also save roles and tablespaces (`globals.sql`, without role passwords) |
| `count_rows_max` | `1000000` | Tables at or below this estimated size are counted exactly, in the same snapshot as the dump. `0` turns it off |
| `pg_dump_args` | `[]` | Extra arguments added to every `pg_dump` call |

## `retention`

Grandfather-father-son. A run is kept if it is one of the newest `keep_last` good runs, or the
newest good run of one of the last `daily` days, `weekly` ISO weeks or `monthly` months that have
backups. Everything else is deleted by `pgguard prune` (or the `run` and `schedule` commands).

| Key | Default |
| --- | --- |
| `keep_last` | `1` |
| `daily` | `7` |
| `weekly` | `4` |
| `monthly` | `6` |

Safety rules that no setting changes:

- If the newest run failed, or failed verification, nothing is deleted.
- Failed runs are deleted only once a newer good run exists.
- Unfinished `.partial` folders are deleted only after a day.
- Folders whose names are not run ids are never touched.

## `restore_test` (optional)

| Key | Default | Meaning |
| --- | --- | --- |
| `enabled` | `true` | |
| `target` | required | libpq connection string of a **scratch** server. Databases named `pgguard_rt_*` are created and dropped there |
| `password_env` | none | Variable holding the scratch server's password |
| `every` | `1d` | How often `run` and `schedule` test the newest backup |
| `row_count_tolerance` | `0.25` | Allowed difference for tables that were not counted exactly |
| `row_count_min_rows` | `100` | Smaller tables are not compared by estimate |
| `exact_count_max_rows` | `5000000` | Larger restored tables are not counted |
| `keep_on_failure` | `false` | Keep the scratch database after a failed test, to look at it |
| `checks` | `[]` | SQL checks, see below |

Each check runs in the restored copy of `database`. It passes when the first column of the first
row is true (or any truthy value).

```yaml
checks:
  - name: every order has items
    database: shop
    sql: select not exists (select 1 from orders o where not exists
           (select 1 from order_items i where i.order_id = o.id))
```

## `alerts`

Alerts go out when something fails. With `notify_on_success: true` they also go out on success.
A ping URL is called after every backup, test and cycle, success or not.

| Key | Default | Meaning |
| --- | --- | --- |
| `label` | `""` | Added to every alert, e.g. `shop-prod` |
| `notify_on_success` | `false` | |
| `stale_after_hours` | `26` | `check` and `status` report a problem if the newest good backup is older |
| `email` | none | `smtp_host`, `smtp_port` (25), `starttls`, `ssl`, `username`, `password_env`, `sender`, `to` (list) |
| `slack` | none | `webhook_url` or `webhook_env` |
| `webhook` | none | `url`, `headers`. Receives a JSON body with the event |
| `ping` | none | `url` of a healthchecks.io-style check. Success is a GET, failure a POST to `url/fail` |

Test every channel with `pgguard doctor --send-test-alert`.

## `schedule`

Used by `pgguard schedule`, the container's default command.

| Key | Default | Meaning |
| --- | --- | --- |
| `backup_every` | `1d` | Time between backup cycles |
| `report_path` | none | Write the HTML report here after every cycle (`status.json` goes next to it) |

## Full example

See [`demo/pgguard.demo.yml`](../demo/pgguard.demo.yml) for a working file, and the README for a
production-style one.
