# Microsoft SQL Server

backup-guard has SQL Server make its own full backup of each database (`BACKUP DATABASE`), and
restores it with `RESTORE DATABASE`. It talks to the server through the Python package
`python-tds`, so **no SQL Server software is needed** on the machine of backup-guard: no ODBC
driver, no `sqlcmd`.

## Versions

| Server | Tested |
| --- | --- |
| 2017, 2019, 2022, 2025 (Developer edition, on Linux) | All tests, from 2017 to 2025, from 2019 to 2022, and on 2022 alone |
| 2016 | Not tested, because it has no image for Linux. It has all commands that are used here |
| 2014 and older | Refused |
| Azure SQL Database, Managed Instance, Fabric | Refused: they cannot write a backup into a folder |

Not tested either: servers on Windows, Express, Web and Standard edition, failover clusters and availability groups, FILESTREAM, and
databases of more than a few gigabytes. `backup-guard doctor` and a restore test show you whether
yours works. Only SQL Server logins are supported, no Windows or Entra accounts.

## The shared folder

SQL Server cannot send a backup over a connection. It writes a file, on its own machine or on a
network share. So backup-guard needs **a folder that both sides see**, and it may have a different
path on each side:

```yaml
source:
  server_dir: /var/opt/mssql/transfer      # what the server calls it, also C:\Transfer or \\nas\sql
  local_dir: /mnt/sql-transfer             # what backup-guard calls it; default: the same
```

- **On the same machine:** any folder that both accounts may use.
- **In containers:** one volume, mounted into both.
- **On two machines:** a network share (SMB or NFS). SQL Server on Windows writes to `\\nas\sql` with
  the account of its service, or with the computer's account.

backup-guard makes each file, has the server fill or read it, and deletes it afterwards, also after
an error. The folder needs **free room for the largest backup**. While a backup or restore runs,
its data is there without the encryption of backup-guard, so keep others out. On Linux, give the
folder a group that both accounts are in:

```bash
groupadd sql-transfer
usermod -aG sql-transfer mssql && usermod -aG sql-transfer backup      # then restart both
install -d -m 2770 -g sql-transfer /srv/sql-transfer
```

In containers, ask for the server's group with `docker exec NAME id -g`; it is 10001 for SQL Server 2022 and
2025, and 0 for older ones. Start backup-guard with it, as in `docker run --group-add 10001 ...`, and
run `chown :10001` and `chmod 2770` on the volume once. `backup-guard doctor` makes an empty file
there and asks the server whether it sees it.

## Configuration

```yaml
source:
  engine: sqlserver
  host: db.example.internal
  user: backup_guard
  password_env: SOURCE_PASSWORD
  server_dir: /var/opt/mssql/transfer
  local_dir: /mnt/sql-transfer
  databases: all                    # or [Shop, Payroll, msdb]

backup:
  storage: /var/backups/sqlserver

restore_test:
  target: host=scratch-db user=sa server_dir=/var/opt/mssql/transfer local_dir=/mnt/scratch-transfer
  password_env: SCRATCH_PASSWORD
  checks:
    - name: orders are fresh
      database: Shop
      sql: select iif(max(created_at) > dateadd(day, -1, sysutcdatetime()), 1, 0) from dbo.orders
```

`all` means every database that is online, without `master`, `model`, `msdb` and `tempdb`. **Add `msdb`
if you use SQL Server Agent:** its jobs live there. A database that is offline or in the state
RESTORING is left out with a warning.

The connection is encrypted unless you set `sslmode: disable`. To check the server's certificate as
well, use `verify-ca` or `verify-full`, with `ssl_ca` for a certificate authority of your own.

## The backup user

```sql
CREATE LOGIN backup_guard WITH PASSWORD = '...';
GRANT VIEW SERVER STATE, VIEW ANY DEFINITION, CONNECT ANY DATABASE TO backup_guard;
GRANT SELECT ALL USER SECURABLES, CREATE ANY DATABASE TO backup_guard;
-- and in each database:
USE Shop;
CREATE USER backup_guard FOR LOGIN backup_guard;
ALTER ROLE db_backupoperator ADD MEMBER backup_guard;
```

| Right | What for |
| --- | --- |
| `db_backupoperator` | Making the backup. SQL Server has no such right for all databases at once. If that is too much work, use a member of `sysadmin` |
| `CREATE ANY DATABASE` | `RESTORE VERIFYONLY`, which checks each new file, asks for it |
| `SELECT ALL USER SECURABLES` | Counting rows. Without it, restored rows are only compared to estimates |
| `VIEW SERVER STATE` | Seeing which tables are being changed, and by whom |
| `VIEW ANY DEFINITION` | `globals.sql`, and counting objects |
| `CONTROL SERVER` | Only for `include_role_passwords` |

A new database without that user makes the backup fail with a clear message, so it cannot be
forgotten.

## What a backup holds

- `Shop.bak`: an ordinary full backup, as the database was at the moment when it finished. It is made
  with `COPY_ONLY`, so it does **not** disturb the differential and log backups of other tools, and
  with `CHECKSUM`, so a page that is damaged on the server makes it fail. SQL Server compresses it.
  Express and Web edition cannot do that, so there it is packed by backup-guard as `Shop.bak.gz`;
  the number in `backup.compress` is only used for these.
- `globals.sql`: the logins, server roles and their rights. Logins keep their SID, which ties them to
  their users in the databases. Without `include_role_passwords` they get a random password that
  nobody knows, and are disabled.

After each backup the server reads the file again (`RESTORE VERIFYONLY`).

Not saved: linked servers, credentials, certificates and keys of `master`, server settings, and
endpoints. A backup of `master` holds them, but it can only be restored over the `master` of a server
of the same version.

## The restore test

backup-guard restores each backup under a new name on the scratch server, and then

- runs `DBCC CHECKDB`, which reads every page of the copy and checks the structure of all tables and
  indexes. For a large database this takes longer than the restore;
- checks that every table is back, and counts its rows. A table that nobody changed during the
  backup has to have **exactly** the same number. For one that was being written to, nobody can know
  the number inside the backup, so it is compared to the server's own count with a tolerance
  (`row_count_tolerance`). In-memory tables are always compared that way;
- compares the number of indexes, keys, constraints, views, procedures, functions, triggers, types,
  schemas and users;
- runs your own checks.

Then it drops the copy. Only administrators can get into a copy while it is there.

The **scratch server** needs the same version as the source or a newer one, because SQL Server never
restores a backup from a newer version. The login needs to be `sysadmin` there. Developer edition is
free for testing, but not on a server that is used in production, so read Microsoft's terms for your
case. Express can restore databases of up to 10 GB (50 GB from SQL Server 2025).

```bash
docker run -d --name scratch-db -e ACCEPT_EULA=Y -e MSSQL_PID=Developer -e MSSQL_SA_PASSWORD=... \
  -v sql-scratch-transfer:/transfer mcr.microsoft.com/mssql/server:2022-latest
```

## Good to know

- **Encrypted databases (TDE).** Their backups are encrypted as well, and **cannot be restored without
  the certificate**. backup-guard names it with each backup, but cannot save it. Export it and its
  private key with `BACKUP CERTIFICATE`, keep both safe, and create it on the scratch server too.
- **Not only the pages in use.** The restored files have the size of the original ones, with all their
  empty space. The scratch server needs that much room.
- **Log backups are not made.** If your database is in the full recovery model, something else has
  to back up its log, or the log grows for ever. backup-guard does not replace that, and it cannot
  recover SQL Server to an exact moment.
- **Another backup of the same database** that is running makes this one wait, for `backup.lock_timeout`
  at most.

## Restoring

```bash
export SAPW=...
backup-guard restore 2026-12-15T020000Z -d Shop --as Shop_restored --password-env SAPW \
  --to "host=db.example.internal user=sa server_dir=/var/opt/mssql/transfer local_dir=/mnt/sql-transfer"
```

The address can also be written as
`sqlserver://sa@db.example.internal:1433?server_dir=/var/opt/mssql/transfer&local_dir=/mnt/sql-transfer`.

- **An existing database or file is never overwritten.** The files of the new database get names of
  their own in the server's default folders for data and logs.
- **You only need some rows:** copy them with
  `INSERT INTO Shop.dbo.orders SELECT * FROM Shop_restored.dbo.orders WHERE ...`.
- **You want to replace the live database:** rename both with `ALTER DATABASE ... MODIFY NAME = ...`.
- **Users without a login** are listed at the end. On a new server, run `globals.sql` first. To tie a user
  to another login, use `ALTER USER ... WITH LOGIN = ...`.
- **What SQL Server switches off** in a restored database (Service Broker, `TRUSTWORTHY`, change data
  capture) is listed too, if the original used it.

### Without backup-guard

The files are ordinary backups. Copy one to the server and restore it there:

```bash
age --decrypt -i secret.key -o Shop.bak Shop.bak.age      # encrypted ones only
gunzip Shop.bak.gz                                        # packed ones only
sqlcmd -S new-db -U sa -i globals.sql
sqlcmd -S new-db -U sa -Q "RESTORE FILELISTONLY FROM DISK = '/transfer/Shop.bak'"
sqlcmd -S new-db -U sa -Q "RESTORE DATABASE Shop FROM DISK = '/transfer/Shop.bak' WITH CHECKSUM,
  MOVE 'Shop' TO '/var/opt/mssql/data/Shop.mdf', MOVE 'Shop_log' TO '/var/opt/mssql/data/Shop.ldf'"
```
