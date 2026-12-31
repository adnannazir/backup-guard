# SAP HANA

A HANA system has a system database and one or more **tenant databases**, which hold the data of the
applications. Where the rest of the documentation says "database", read "tenant":
`databases: [HDB]` backs up the tenant `HDB`.

backup-guard has HANA make its own complete data backup of each tenant (`BACKUP DATA`), and recovers
it into a **new tenant** (`RECOVER DATA`) to test it. Everything goes through SQL, so it needs no
access to the operating system of the server.

## Versions

| Server | Tested |
| --- | --- |
| HANA 2.0 SPS 08, revision 89 (express edition) | All tests, on one system |
| Other releases of HANA 2.0 | Not tested |
| HANA 1.0, HANA Cloud | Not supported |

**Test it on your own system before you rely on it.** Not tested: the full (not express) edition, a
scratch system that is not the source, systems with several hosts, system replication,
extended storage, and tenants of more than a few gigabytes. Do not use it as the only backup
of an SAP system: SAP supports backups made with its own tools and with certified ones.

## Installing SAP's driver

The Python package `hdbcli` comes from SAP, under SAP's developer license. It is therefore not part
of `backup-guard[all]` and not in the Docker images. Read the
[license](https://pypi.org/project/hdbcli/) and install it yourself, next to backup-guard:

```bash
pip install hdbcli                         # in the same virtual environment
pipx inject backup-guard hdbcli            # when you installed backup-guard with pipx
```

## The shared folder

HANA writes its backups as files on its own machine. So backup-guard needs **a folder that both sides
see**, such as an NFS share, or a volume of two containers. It may have a different path on each side:

```yaml
source:
  server_dir: /hana/transfer               # what the server calls it
  local_dir: /mnt/hana-transfer            # what backup-guard calls it; default: the same
```

The files are deleted from there after each backup and restore, also after an error. The folder
needs **free room for the largest tenant**, and even an empty one takes 150 MB. HANA lets only its own
group (`sapsys`) read its files, so let backup-guard run as a member of that group:

```bash
usermod -aG sapsys backup
install -d -m 2770 -o hdbadm -g sapsys /srv/hana-transfer
```

HANA has no way to ask whether it sees a file. So `doctor` can only check the side of backup-guard, and
the first backup tells you when the two paths are not the same folder.

## Configuration

```yaml
source:
  engine: hana
  host: hana.example.internal
  port: 30013                       # the system database: 3NN13 for the instance NN
  user: BACKUP_GUARD                # a user of the system database
  password_env: SOURCE_PASSWORD
  tenant_user: BACKUP_GUARD         # a user in every tenant
  tenant_password_env: TENANT_PASSWORD
  server_dir: /hana/transfer
  local_dir: /mnt/hana-transfer
  databases: all                    # or [HDB]

backup:
  storage: /var/backups/hana
  timeout: 6h
  compress: 1                       # 6 is much slower and saves little; 0 for none

restore_test:
  target: host=hana-scratch port=30013 user=SYSTEM server_dir=/hana/transfer local_dir=/mnt/scratch
  password_env: SCRATCH_PASSWORD
  every: 1w
  checks:
    - name: orders are fresh
      database: HDB
      sql: select case when max(created_at) > add_days(current_utctimestamp, -1) then 1 else 0 end
           from shop.orders
```

`all` means every tenant that is running; a stopped one is left out with a warning. HANA express uses
the port 39017 for its system database.

The connection is encrypted unless you set `sslmode: disable`. To check the server's certificate as
well, use `verify-ca` or `verify-full`, with `ssl_ca` for a certificate authority of your own.

## The backup users

In the system database:

```sql
CREATE USER backup_guard PASSWORD "..." NO FORCE_FIRST_PASSWORD_CHANGE;
GRANT CATALOG READ, DATABASE BACKUP OPERATOR TO backup_guard;
```

In each tenant, only to see which tables, rows and objects there are. This user cannot read any
data:

```sql
CREATE USER backup_guard PASSWORD "..." NO FORCE_FIRST_PASSWORD_CHANGE;
GRANT CATALOG READ TO backup_guard;
```

Password rules may make these passwords expire. `ALTER USER backup_guard DISABLE PASSWORD LIFETIME`
stops that.

## What a backup holds

- `HDB.tar.gz`: the files of a complete data backup, exactly as HANA wrote them, in one tar file. It
  holds everything in the tenant, with its users, their passwords and their rights, as it was when the
  backup began.
- `globals.sql`: the tenants and the changed settings of the system, as statements to look things up
  and to repeat by hand. Values that may be secrets are left out.

**Backups that HANA encrypts itself** (`ALTER SYSTEM BACKUP ENCRYPTION ON`) can be made, but neither tested nor
restored by backup-guard: a new tenant does not have the root keys that they were encrypted with, not even on the
same system. The restore test fails then, and `doctor` warns. Leave that setting off for the tenants that backup-guard
backs up, and use [`backup.encryption`](encryption.md) instead.

Not saved: the **system database**. It can only be recovered over the same system, so a backup of it
cannot be tested. Make one with SAP's tools after each change of tenants or system users.

### Other backups of the same system

**HANA counts these as ordinary backups.** Every incremental or differential backup that another tool
makes afterwards builds on the last complete one, and that may then be the one of backup-guard. To
recover from such a backup, you need the files of both. `doctor` warns when it finds incremental or
differential backups of the last 30 days. Then either let the other tool make only complete ones, or
make those of backup-guard right before its next complete backup.

backup-guard does not back up the log. In the log mode `normal`, HANA's own log backups have to go on,
as they do by default. They also give you recovery to an exact moment, which backup-guard cannot do for
HANA. Entries of old backups stay in HANA's backup catalog, where `BACKUP CATALOG DELETE` removes them.

## The restore test

For each tenant, backup-guard

1. creates a tenant `BACKUP_GUARD_RT_...` on the scratch system and recovers the backup into it,
2. restarts it once, to give its `SYSTEM` user a random password, because all passwords in it are those
   of the original. That works even when `SYSTEM` is deactivated in the original,
3. runs HANA's own checks of the catalog and of all tables (`CHECK_CATALOG` and
   `CHECK_TABLE_CONSISTENCY`),
4. checks that every table is back, and compares the rows. A column table that was in memory and that
   nobody changed during the backup has to have **exactly** the same number. Others are compared to
   HANA's own count with a tolerance, or skipped when the source did not have them in memory,
5. compares the number of views, procedures, functions, indexes, sequences, users and so on, and runs
   your own checks,
6. stops and drops the tenant.

Even for a tiny tenant this takes about a minute and a half, mostly for creating and dropping it. Your
checks run as `SYSTEM`. When it may not read a table, they run again as the owner of the schema that
is named in the statement.

The **scratch system** needs the same release as the source or a newer one, and enough memory for one
more tenant. Its user needs `DATABASE ADMIN`, `INIFILE ADMIN` and `CATALOG READ`. The source itself can be
used with `allow_same_server: true`, but a full copy of a tenant then takes memory from it.
[HANA express](https://hub.docker.com/r/saplabs/hanaexpress) is free, under SAP's developer license,
for up to 32 GB of memory:

```bash
docker run -d --name hana-scratch --hostname hana-scratch --ulimit nofile=1048576:1048576 \
  -v ./hana:/hana/mounts -v hana-transfer:/hana/transfer saplabs/hanaexpress:latest \
  --agree-to-sap-license --passwords-url file:///hana/mounts/password.json
```

Each test leaves a file of a few hundred bytes in HANA's folder for backup catalogs.

## Restoring

```bash
export SYSPW=...
backup-guard restore 2026-12-15T020000Z -d HDB --as HDB_RESTORED --password-env SYSPW \
  --to "host=hana.example.internal port=30013 user=SYSTEM server_dir=/hana/transfer
        local_dir=/mnt/hana-transfer tenant_user=CHECKER tenant_password=..."
```

- **An existing tenant is never changed.** The new one gets a name in capitals.
- **Its users and passwords are those of the original.** `tenant_user` is one of them, and is only
  needed to compare the tables at the end. Counting takes the right `TABLE ADMIN`, or the right to read
  them. Without such a user, the tenant is there and works, and the command says that it was not
  compared.
- **You want to replace the live tenant:** stop and rename both, with
  `RENAME DATABASE HDB TO HDB_OLD`, or let the application use the new one.
- **You only need some tables:** `EXPORT` them from the new tenant and `IMPORT` them into the live one.
- **To forget a tenant again:** `ALTER SYSTEM STOP DATABASE HDB_RESTORED`, then
  `DROP DATABASE HDB_RESTORED`.

### Without backup-guard

```bash
age --decrypt -i secret.key -o HDB.tar.gz HDB.tar.gz.age         # encrypted ones only
tar xzf HDB.tar.gz -C /hana/transfer --transform 's/^/HDB_/'     # HDB_databackup_0_1 and so on
hdbsql -d SYSTEMDB -u SYSTEM 'CREATE DATABASE HDB SYSTEM USER PASSWORD "..." NO START'
hdbsql -d SYSTEMDB -u SYSTEM "RECOVER DATA FOR HDB USING FILE ('/hana/transfer/HDB') CLEAR LOG"
```
