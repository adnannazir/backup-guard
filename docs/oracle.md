# Oracle Database

In Oracle, the thing that holds an application's tables is a **schema**. So where the rest of the
documentation says "database", read "schema": `databases: [SHOP]` backs up the schema `SHOP`, and
`restore -d SHOP --as SHOP_RESTORED` makes a second one beside it. Names are usually in capitals.

backup-guard uses **Data Pump**, the export and import that is built into every Oracle Database. It
runs inside the server and is started through SQL, so **no Oracle software is needed** on the
machine of backup-guard: no client, no `expdp`, only the Python package `oracledb`.

## Versions

| Server | Tested |
| --- | --- |
| Oracle Database 18c (XE), 21c (XE), 26ai (Free, 23.26) | All tests, on every change |
| 19c | Not tested: Oracle has no image of it that works without an account. It lies between the tested versions and has the same Data Pump interface |
| 12.2 and older | Refused |

Not tested either: Enterprise Edition features such as Label Security or Database Vault, RAC,
Amazon RDS and Autonomous Database. `backup-guard doctor` and a restore test show you whether yours
works.

## Configuration

```yaml
source:
  engine: oracle
  host: db.example.internal
  service: APPPDB                   # the pluggable database, not the container database
  user: backup_user
  password_env: SOURCE_PASSWORD
  databases: [SHOP, PAYROLL]        # schemas; or all

backup:
  storage: /var/backups/oracle
  min_free_space_gb: 20

restore_test:
  target: host=scratch-db service=FREEPDB1 user=system
  password_env: SCRATCH_PASSWORD
  checks:
    - name: orders are fresh
      database: SHOP
      sql: select 1 from orders where created_at > systimestamp - interval '1' day
           fetch first 1 row only
```

`all` means every schema that has objects, apart from those that Oracle made. One config is for one
pluggable database. A check passes when the first column of the first row is not `0`, not empty and
not null. In Oracle before 23, a comparison cannot stand alone after `select`; use `case` or `where`.

## The backup user

```sql
CREATE USER backup_user IDENTIFIED BY "..." DEFAULT TABLESPACE users QUOTA 200M ON users;
GRANT CREATE SESSION, CREATE TABLE TO backup_user;
GRANT DATAPUMP_EXP_FULL_DATABASE TO backup_user;
GRANT READ, WRITE ON DIRECTORY data_pump_dir TO backup_user;
```

| Right | What for |
| --- | --- |
| `CREATE TABLE` and a quota | Data Pump keeps the state of a running job in a table of this user |
| `DATAPUMP_EXP_FULL_DATABASE` | Exporting the schemas of others. The role can read the whole database, so treat this account like an administrator |
| `READ`, `WRITE` on a directory | See below |
| `EXEMPT ACCESS POLICY` | Only if you use row-level policies (VPD). Without it, the export fails with ORA-39181 instead of quietly saving only some rows |

## The way of the files

Data Pump can only write to a folder on the **server**, which Oracle knows by the name of a
directory object. backup-guard uses `DATA_PUMP_DIR`, which every database has; choose another one
with `source.directory`. For each schema it:

1. has the server write the export into that directory,
2. reads the file over the database connection, compresses it on its own machine and takes its
   checksum,
3. deletes the file and its log from the server, also after an error.

So the server needs **free room for the largest schema, uncompressed**, in that directory. While an
export runs, the file can be read by whoever may read the directory. Compression inside Data Pump
is not used, because it needs a paid option of Oracle.

If the program or the server is killed in the middle, the next backup of the same schema stops what
is left of the old job and replaces its file.

## What a backup holds

- `SHOP.dmp.gz`: an ordinary Data Pump file for each schema, as it was at one point in time (a
  system change number, SCN). Tables with their data, indexes, constraints, views, materialized
  views, sequences, triggers, procedures, packages, types, synonyms, jobs, queues, comments and
  rights on these objects. Reads and writes go on during the export.
- `globals.sql`: the accounts and roles of the pluggable database with their rights and quotas,
  profiles and directories. Without `include_role_passwords`, the accounts have no password and are
  locked. On Oracle 23 and newer that option has no effect, because only `SYS` can see the hashes.

Schemas are saved one after the other, so each one is consistent in itself, but two schemas are not
from the same moment.

Not saved: public synonyms, tablespaces, database parameters, wallets and keys, common users
(`C##...`), and schemas that Oracle made. Keep the statements that create your tablespaces with your
installation notes.

After each export, backup-guard reads its log and fails on any error in it. It compares the tables
in the export with those in the server, and counts the rows of tables up to `count_rows_max` a
second time, at the very same SCN.

## The scratch server

It needs the same version as the source or a newer one. Oracle Database Free is enough for up to
12 GB of data. These [community images](https://hub.docker.com/r/gvenzl/oracle-free) work without an
account. Read the
[licence of Oracle Database Free](https://www.oracle.com/downloads/licenses/oracle-free-license.html)
before you use one:

```bash
docker run -d --name scratch-db -e ORACLE_PASSWORD=... gvenzl/oracle-free:23-slim-faststart
```

Use `system` there, or a user like this:

```sql
CREATE USER restore_user IDENTIFIED BY "..." DEFAULT TABLESPACE users QUOTA 200M ON users;
GRANT CREATE SESSION, CREATE TABLE TO restore_user;
GRANT DATAPUMP_IMP_FULL_DATABASE TO restore_user;
GRANT READ, WRITE ON DIRECTORY data_pump_dir TO restore_user;
```

The copies are schemas named `backup_guard_rt_*`, without a password and locked. They are dropped
after each test. Tablespaces that the scratch server does not have are replaced by its default one,
so you do not have to create them.

A test does not include what would start to work: jobs, schedules, refreshes of materialized views,
and database links. The report says how many there were.

## Good to know

- **Types and views of other schemas.** The scratch server only has the schema that is being tested.
  Views and code that use another schema do not compile there, and foreign keys into another schema
  cannot be made. The report mentions them, and the test goes on. A *table* with a column of a type
  from another schema cannot be made at all, so that test fails (ORA-39117).
- **Tables that change their structure** during the export, or a few seconds before it, cannot be
  read at the chosen SCN (ORA-01466). backup-guard tries again twice. When objects were added or
  dropped meanwhile, the backup fails and the next one is good.
- **Long exports** need old versions of rows. If they are gone, the export fails with ORA-01555.
  Raise `undo_retention`, or export at a quieter time.
- **Encrypted columns** (Transparent Data Encryption) are in clear text in the export. Use encrypted
  off-site copies, and protect the storage folder.
- **Database links** come back with their passwords, so the export contains them in a form that can
  be turned back. One more reason to protect it.
- **External tables** are saved without the files they point to, temporary tables without rows.
- **Optimizer statistics** are not in the export. `restore` collects new ones at the end. Settings
  that you made with `dbms_stats`, such as locked statistics, have to be made again. (Exporting
  them can make Data Pump run in circles for ever; we saw this on 18c.)
- **Speed.** Data Pump needs half a minute or more to collect the definitions, even for a tiny
  schema. On an old database, `dbms_stats.gather_dictionary_stats` makes it faster.

### Why not RMAN

RMAN copies the files of the whole database, and with the archived redo logs it can go back to any
second. For a large production database **you want RMAN as well**, or a copy made by your storage.
backup-guard does not run it, because RMAN works only with Oracle's own programs on the database
server, writes to the disks or tapes of that server, and can be tested only with a second full
installation of the same version. backup-guard adds what RMAN does not give you: independent
files off the server, that can be read by any newer version and are restored and checked every day.

## Restoring

```bash
export ORAPW=...
backup-guard restore 2026-12-15T020000Z -d SHOP \
  --to "host=db.example.internal service=APPPDB user=system" --password-env ORAPW --as SHOP_RESTORED
```

The address can also be written as `oracle://system@db.example.internal:1521/APPPDB`. The connecting
user needs the rights of `restore_user` above.

- **You only need some rows:** copy them from the restored schema into the live one with
  `INSERT INTO shop.orders SELECT * FROM shop_restored.orders WHERE ...`.
- **You want to replace the live schema:** Oracle cannot rename one. Stop the application, drop the
  broken schema (when you are sure) and restore without `--as`. Or let the application use
  `SHOP_RESTORED`.
- **A copy under another name** has no password, and is without jobs, refreshes, database links and
  logs of materialized views, so nothing is done twice. Give it a password with
  `ALTER USER SHOP_RESTORED IDENTIFIED BY "..." ACCOUNT UNLOCK;`.
- **Code that names its schema**, such as `shop.orders` inside a procedure, still means the original.
  backup-guard lists such objects after the restore.
- **Errors about missing users or roles** (ORA-01917, ORA-01919): run `globals.sql` first, or add
  `--no-owner` to leave out the rights of others.

A schema is only ever restored into a new name, or into an account that has no objects yet. So on a
new server, make the accounts first and then fill them:

```bash
sqlplus sys@//new-db/APPPDB as sysdba @globals.sql           # after creating your tablespaces
backup-guard restore -d SHOP --to "host=new-db service=APPPDB user=system" --password-env ORAPW
```

Repeat the last line for each schema. Here the jobs come back as well, and start to work. Then give
each account a password again: `ALTER USER shop IDENTIFIED BY "..." ACCOUNT UNLOCK;`, unless you
saved the password hashes. `globals.sql` is run as `SYS`, because only `SYS` may give rights on its own
packages, such as `DBMS_LOCK`.

### Without backup-guard

The files are ordinary Data Pump files. Copy one to the server, into the folder of a directory
object, and use Oracle's `impdp` there:

```bash
age --decrypt -i secret.key -o SHOP.dmp.gz SHOP.dmp.gz.age      # off-site copies only
gunzip SHOP.dmp.gz
sqlplus sys@//localhost/APPPDB as sysdba @globals.sql          # the account has to exist
impdp system@//localhost/APPPDB directory=DATA_PUMP_DIR dumpfile=SHOP.dmp
```

To restore under another name, create that account first and add
`remap_schema=SHOP:SHOP_RESTORED transform=oid:n`. A table that exists already is skipped, not
overwritten.
