# Encrypted backups

Whoever can read your backups can read your databases. With `backup.encryption`, the backups are encrypted
on the backup disk too, and not only off-site: dumps, copies of whole servers, the WAL and the binary log.
A stolen disk, a copied folder or a shared file server then gives away no data.

The files are in the [age](https://age-encryption.org) format. Encrypting takes a **public** key. Only the
matching **secret** key opens them again.

## If the secret key is lost, the backups are lost

Nobody can open them without it: not you, not us, not backup-guard. There is no second way in.
So before you turn this on:

1. Make **two** key pairs, one for every day and one for emergencies. Either of the two secret keys opens
   everything.
2. Keep the secret key for emergencies away from the backup server and from the bucket, for example in a
   password manager and on paper in a safe. It is one line of text.
3. Restore something with that key, as you would have to on a bad day. See [below](#restoring).

A key cannot be added to backups that are encrypted already. So have both from the start.

## Turning it on

```bash
backup-guard keygen -o /etc/backup-guard/secret.key     # prints the public key
backup-guard keygen -o emergency.key                    # the same again; keep this file elsewhere
```

```yaml
backup:
  storage: /var/backups/pg
  encryption:
    recipients:
      - age1...                                         # for every day
      - age1...                                         # for emergencies
    identity_file: /etc/backup-guard/secret.key
```

It needs the `encryption` extra, which is part of `backup-guard[all]` and of the Docker images. SSH keys work
as well, `ssh-ed25519` and `ssh-rsa`, if they have no passphrase.

`backup-guard doctor` tries whether the secret key opens what the public keys encrypt, and says if other
users can read it, or if it lies in the same folder as the backups.

## With or without the secret key on the backup server

Backups are made with the public keys alone. What the secret key is needed for is looking into them again:

| | With `identity_file` | Without |
| --- | --- | --- |
| Backups, WAL and binary log, off-site copies, retention | yes | yes |
| Finding damaged files with checksums | yes | yes |
| Checking that a dump or a copy is complete | yes | once, just before it is encrypted |
| **Restore tests and recovery tests** | yes | **no**, so they have to be turned off |
| Someone who takes over the backup server can read the backups | yes | no, but see below |

We suggest having it there, readable only for the user of backup-guard, and on another disk than the
backups. A backup that has never been restored is only a hope, and the backup server knows the password of
the database anyway.

If you decide against it, turn the tests off, and test from another machine that has the key:

```yaml
backup:
  storage: /var/backups/pg
  encryption:
    recipients: [age1..., age1...]
restore_test: {target: host=scratch-db user=postgres, enabled: false}
physical: {restore_test: {enabled: false}}
```

## What stays readable

**Always**, because backup-guard needs it to work without the secret key:

- `manifest.json` of each backup and the files in `state/`: the address of the server, names of
  databases, tables and the backup user, numbers of rows, sizes, times, checksums, error messages. No rows.
- File names, which contain the names of databases.
- `backup_manifest` of PostgreSQL's physical backups: names, sizes and checksums of the server's files. The next
  incremental backup needs it.
- `sealed.jsonl` next to the WAL and the binary log: checksums and lengths. And the `.history` files of the WAL,
  which hold only positions.
- The HTML report, `status.json` and the metrics, as before.

**While a backup is made.** The database programs write plain files, so a file is encrypted when it is finished,
and the plain one is deleted right after that:

- One dump at a time.
- A copy of a whole server until all of it is there. For MySQL and MariaDB, there is also the copy of the data
  directory in `physical.restore_test.work_dir`, until it is packed and has been started once.
- For Oracle, the export in the directory object on the database server. See [Oracle](oracle.md#the-way-of-the-files).
- For SQL Server and SAP HANA, the files in the [shared folder](sqlserver.md#the-shared-folder), also while one is
  restored.

**While WAL or a binary log is received**, its newest part: the one or two newest WAL files in `incoming/`
(usually 16 MB each), or the `.part` file of the binary log (at most about 16 MB). Each is encrypted when it is
finished.

**While a restore test runs**, the data is on the scratch server, or in `physical.restore_test.work_dir`. By default
that is a folder inside `storage`. It is deleted after the test.

**When you restore**, what you restore, of course. Also:

- `restore --jobs 2` or more makes a readable copy of the dump first, because `pg_restore` has to jump around in it.
  With one job, nothing is written.
- Recovery of PostgreSQL to an exact moment puts the WAL that it needs into the folder `backup-guard-wal` in the new
  data directory, decrypted, because the server fetches it by itself. Delete that folder when the server
  is open for writing. The output reminds you.

If a backup is killed, the next one deletes what it has left readable.

### Deleted is not gone

A deleted file can often be brought back from a disk, until something else is written there. If that matters to
you, let the plain files go to a place where it does not:

```yaml
backup:
  storage: /var/backups/pg
  encryption:
    recipients: [age1..., age1...]
    identity_file: /etc/backup-guard/secret.key
    work_dir: /run/backup-guard            # a RAM disk, or a disk that is encrypted as a whole
physical:
  restore_test:
    work_dir: /encrypted/scratch           # the unpacked server, so it needs far more room
```

`backup.encryption.work_dir` needs room for your largest dump, and with physical backups for the packed copy of
the whole server. The newest WAL and binary log are always in the storage folder. If that is too much, encrypt the
whole disk instead, or as well.

## Off-site copies

What is encrypted on this disk goes off-site as it is. What is not, such as the full manifest, is encrypted
for the same keys on the way. So nothing but `backup.encryption` is needed: leave `remote.encryption` out.
If you do set it, it has to name the same public keys.

`fetch` brings back exactly the files that were here, still encrypted. The commands that restore them take
the secret key with `--identity`.

If you have used `remote.encryption` alone until now, you can keep the key: move its `recipients` to
`backup.encryption`, or name them in both places.

## Backups from before

Backups that you have already stay as they are, and stay good: they are tested, restored and copied off-site
like the new ones, and go when their time is over. The same is true for the WAL and the binary log, so a
recovery can begin with a readable backup and go on with an encrypted log.

`doctor` lists them. To encrypt them now:

```bash
backup-guard encrypt --dry-run     # what would be done
backup-guard encrypt               # all backups of this server, and its WAL or binary log
```

Each file is encrypted, compared with its checksum, and read back if the secret key is here. Only then is the
readable one deleted. It can be interrupted at any time and started again. Backups that are not good are left as
they are.

Copies that are off-site already are not touched.

## Changing the keys

Put the new public keys into the config. From then on, new backups are encrypted for them. The older ones still need
the older secret key: **keep it until the last backup that was made for it is gone**, here and off-site.
`identity_file` may hold several secret keys, one per line, so restore tests go on with both.

To turn encryption off again, take the section out. New backups are readable then. To read the older ones, add the
key with `--identity`.

Versions before 0.9 cannot read encrypted local backups and would report them as damaged.

## Restoring

With the secret key in the config, the commands work [as always](restore.md). Anywhere else, add `--identity`:

```bash
backup-guard restore --from /mnt/disk/2026-12-15T020000Z -d shop --to "host=newdb user=postgres" \
  --identity emergency.key
```

### Without backup-guard

```bash
age --decrypt -i secret.key shop.dump.age > shop.dump                  # PostgreSQL
age --decrypt -i secret.key shop.sql.gz.age | gunzip | mysql shop      # MySQL, MariaDB
age --decrypt -i secret.key base.tar.gz.age | tar -xz -C data          # a copy of a whole server
```

Where there is no `age`, `backup-guard decrypt FILE -o OUTPUT --identity secret.key` does the same. For the
rest, see [Restoring without backup-guard](restore.md#without-backup-guard). To replay WAL by hand, decrypt it
into a folder first, and let `restore_command` look there.

## What it does not do

- **It is no protection against changes.** Anyone who can write to the storage folder can delete a backup, or put
  another one in its place: the public key is no secret. See [Security](../SECURITY.md).
- **It does not hide the data from the backup server** while a backup is made. That machine can read the database.
- **It takes a little time.** With a PostgreSQL database of 841 MB on our test machine, a dump took 23 seconds instead of
  22, a copy of the whole server 19 instead of 16, and unpacking that copy 8 instead of 6. The files get no larger.
