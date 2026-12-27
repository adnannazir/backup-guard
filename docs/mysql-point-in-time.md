# MySQL and MariaDB: recovery to an exact moment

A backup from last night does not bring back what was written this morning. MySQL and MariaDB can
write every change into their binary log. When backup-guard receives that log all the time, a backup and
the log after it lead to **any moment since that backup**: a minute before the wrong `DELETE`, or
seconds before the disk died.

PostgreSQL has [a page of its own](point-in-time.md).

## Turning it on

The server needs these settings. They are the default of MySQL 8.0 and later. In MariaDB and in MySQL
[5.5, 5.6 and 5.7](mysql.md#mysql-55-56-and-57) you have to set them, and restart the server. MySQL 5.x
wants a `server_id` too:

```ini
[mysqld]
log_bin = binlog
binlog_format = ROW
```

The backup user needs more rights than for backups alone:

```sql
-- MySQL
GRANT RELOAD, REPLICATION CLIENT, REPLICATION SLAVE ON *.* TO backup_user@'%';
-- MariaDB
GRANT BINLOG MONITOR, REPLICATION SLAVE ON *.* TO backup_user@'%';
```

Then add one line to the config:

```yaml
binlog: {}
```

and receive the log in one of two ways:

- **`backup-guard schedule`** does it by itself, beside the backup cycle.
- **With cron or a timer**, run `backup-guard receive-binlog` as a service that is always on. There is
  a [systemd unit](../examples/systemd/backup-guard-binlog.service) for it.

**Only backups that were made with `binlog` in the config can be used.** So take one at once:

```bash
backup-guard doctor
backup-guard backup
backup-guard status            # Recovery to any moment: from ... until 3.1s ago
```

For the server, backup-guard is one more replica. No `mysqlbinlog` is needed on its machine.

### How long the server keeps its log

Unlike PostgreSQL, the server does not wait for backup-guard. It deletes its log after
`binlog_expire_logs_seconds`: 30 days by default in MySQL, 10 days in recent versions of MariaDB. In MySQL
5.x it is `expire_logs_days`, and by default it keeps everything. While
backup-guard is down for less than that, nothing is lost. After that there is a hole. backup-guard
begins again at the present and reports the hole, and the next backup closes it.

Recent versions of MariaDB keep the log for as long as no replica is connected
(`slave_connections_needed_for_purge`), and backup-guard counts as one. So when you stop using this for
good, look at the size of the log on the server.

## Going back

Choose one:

| Option | Goes to |
| --- | --- |
| `--to-time '2026-12-25 14:05:00+01:00'` | Everything that was committed before then. The time zone is required (`Z` is UTC). MySQL 8.0 and later note commits to the microsecond, MariaDB and MySQL 5.x to the second |
| `--to-position binlog.000012:4711` | Everything before this position in the log |
| `--to-latest` | All that has been received |

You need a **server without any databases**, of the same version as the original or a newer one, and a
user on it with all rights:

```bash
docker run -d --name restored -p 3307:3306 -e MYSQL_ROOT_PASSWORD=... mysql:8.4

export MYPW=...
backup-guard restore-server --to 'host=127.0.0.1 port=3307 user=root' --password-env MYPW \
  --to-time '2026-12-25 14:05:00+01:00'
```

This takes the newest backup from before that moment and reads the log after it once, to see that the
moment can be reached and that everything on the way can be replayed. Only then does it load the dumps
and replay the log. The original server is not touched, so you can take the rows that you need from
the restored one with `mysqldump` or `SELECT`.

- **Why an empty server?** Statements in the log name their databases, so the databases have to keep
  their names. A server that has any is refused.
- **Only some databases:** `-d shop -d customers`. The others are left out.
- **Accounts and rights** are not recovered. `globals.sql` of the backup has them as they were then.
- **Events** come back enabled, but the event scheduler of the server is switched off, so that nothing
  starts to work by surprise. `SET GLOBAL event_scheduler = ON` starts them.
- **You don't know the exact moment?** Recover to a first guess, look, and repeat with another time on
  a fresh server. To see what was in the log, put the pieces of a file together and use the program of
  the database: `gunzip -c binlog.000012.*.gz > binlog.000012; mysqlbinlog -v binlog.000012`. The pieces
  are in `<storage>/binlog/<server>/<beginning of the log>/`. The newest one is still being written and
  not compressed: append it with `cat binlog.000012.*.part >> binlog.000012`.

### From a copy of the whole server

With [physical backups](mysql.md#copies-of-the-whole-server), you need no server to load anything into,
and a large one is back much sooner:

```bash
backup-guard restore-cluster -D /var/lib/mysql-restored --to-time '2026-12-25 14:05:00+01:00'
```

backup-guard unpacks the newest copy from before that moment, starts it where nobody else can reach it,
replays the log, and stops it again. What is left is a data directory at that moment, ready to be
started. `--to-position` and `--to-latest` work as above.

- It is always the whole server. For a few rows, start the restored folder on another port and copy
  them over.
- Accounts are as they were when the copy was made. Later changes to them are not replayed; the output
  counts them.
- MySQL's files belong to the version that backup-guard has used, as after an upgrade. So start them with
  the same version or a newer one.

### When the backup server is gone too

```bash
backup-guard fetch --binlog -o /srv/recovery --identity secret.key
backup-guard restore-server --from /srv/recovery/2026-12-20T020000Z --to 'host=... user=root' \
  --password-env MYPW --to-latest
```

For a copy of the whole server, add `--type physical` to the first command and use `restore-cluster` for
the second. See [Restoring](restore.md#the-backup-server-is-gone-too) for the config that the first command needs.

### After a restore

What was recovered is not in the binary log of the new server. So attach replicas only after you have
copied the data to them. When the new server takes the place of the original one, point backup-guard to it and
make a new backup at once: the log of another server is another log.

### Without backup-guard

Each dump says in its first lines at which position it was made:

```bash
gunzip -c shop.sql.gz | grep -m1 'LOG_POS'     # ... SOURCE_LOG_FILE='binlog.000012', SOURCE_LOG_POS=4711
```

(If the names end with `.age`, [decrypt](encryption.md#without-backup-guard) the files first.)

Load it into a database with the same name, put the files of the log together as above, and replay the
one database from there on, all files in one command:

```bash
mysqlbinlog --database=shop --start-position=4711 --stop-datetime='2026-12-25 14:05:00' \
  binlog.000012 binlog.000013 | mysql
```

In MariaDB the program is `mariadb-binlog`. `mysqlbinlog` comes with the packages of MySQL, but not
with its official Docker images. It takes a time in the time zone of your shell. With `--database`, it
leaves out statements that were run while another database was in use, even when they changed this one.

## How much can be lost

- **The database server dies:** what was written in the last moments, usually less than a second.
  backup-guard receives the log as it is written, but does not make transactions wait for it.
- **Both machines die:** what was not off-site yet. New parts of the log are copied every
  `offsite_every`.
- **Not in the log:** whatever was done with `SET sql_log_bin = 0`, and changes to databases that the
  server leaves out with `binlog_do_db` or `binlog_ignore_db`.

## What cannot be replayed

backup-guard finds these when it reads the log, before it touches a server, and says where they are.
A newer backup is the way around each of them.

- **Rows that were changed by a statement**, when a session or the server had another `binlog_format`
  than `ROW`. `status` and `check` report this as soon as it happens.
- **`ALTER TABLE ... IMPORT TABLESPACE`**: the file is not in the log.
- **XA transactions** that were prepared before the backup and committed after it.
- **`RENAME TABLE` between databases**, when only one of the two is recovered.

These are left out, and the output lists them: statements about plugins, servers and loadable
functions.

## How it is checked

- Every event has a checksum, which is compared when it arrives. The whole archive is read again every
  `backup.reverify_every`.
- The pieces say where they belong, so a hole is noticed, and `status`, `check` and the metrics report
  it. A piece that turns out to be damaged counts as missing.
- `check` reports when the newest part of the log is older than `max_lag`.
- **The recovery test** proves that all of it works together. Once a week, backup-guard notes one exact
  position in the log and a checksum of every table at that position (InnoDB tables up to
  `backup.count_rows_max` rows). It loads the newest backup into the scratch server, replays the log to
  that position, and compares every table: the same number of rows with the same contents. The time that
  this takes is what a real recovery takes. `backup-guard restore-test --binlog` does it now.

With physical backups as well, the test takes turns: once from a dump on the scratch server, and the next
time from a copy that backup-guard starts itself. `restore-test --binlog --type physical` chooses. A kind
that has failed is tested again until it passes.

The databases keep their names in this test too, so **the scratch server must have no databases of its
own**. backup-guard notes there what the test creates and drops exactly that. If you cannot give it such
a server, take physical backups, whose test needs none, or set `restore_test_every: null`.

## What it asks of the server

- **MySQL:** to know its position, each dump stops all writes for the moment in which `mysqldump` connects
  and opens its snapshot (`FLUSH TABLES WITH READ LOCK`). That is usually a fraction of a second, and never
  more than two. The weekly test does it once as well. If the server cannot give the lock within a second,
  because long statements are running, backup-guard gives up, lets the others go on, and tries again a
  little later, 30 times. If it never works, the dump is made without its position. It is a good backup, but
  recovery to any moment cannot start from it, and `status` says so.
- **MariaDB** needs no lock.
- Receiving is as much work as one more replica.

## Size and speed

The log is packed with fast gzip, and kept from the start of the oldest backup that you keep. So
`retention` decides how far back you can go and how much space that takes.

A recovery from dumps loads them first, which is the slow part for large databases;
[a copy of the whole server](#from-a-copy-of-the-whole-server) is much faster. Replaying is done one
transaction after the other, like in a simple replica. On our test machine, 33,000 small transactions took
6 seconds. Changes of many rows in a table without a primary key take much longer, because the server
looks for each row in the whole table; `doctor` counts such tables.

## Good to know

- **FLOAT columns** lose digits in a dump ([why](mysql.md#good-to-know)). In a table without a primary
  key, the server finds a changed row by comparing all its columns, so an `UPDATE` or `DELETE` in such a
  table may not find its row. The recovery then stops with an error. Use `DOUBLE`, or a primary key.
- **Tables that are not InnoDB** may have changed while they were saved, and then the log does not fit
  exactly. Convert them, or back up when nobody writes.
- **AUTO_INCREMENT**: numbers that were taken by a transaction that was rolled back may be given again.
- **Encrypted binary logs** work with MySQL, because it sends them decrypted. MariaDB's `encrypt_binlog`
  is not supported, and neither is the new `binlog_storage_engine` of MariaDB 12.3.
- **After a failover** to another server, the log is another one. Point backup-guard to the new server; the
  next backup starts a new range.
