# Contributing

Bug reports and pull requests are welcome. For a bug, please add the output of `backup-guard doctor`
and the versions of backup-guard and your database. Remove host names if you like; passwords are masked
already.

## Setting up

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
pytest -n auto
ruff check . && ruff format --check .
```

The integration tests start their own throw-away PostgreSQL servers. They need `initdb` and the
other server programs, and an ordinary user, because PostgreSQL refuses to run as root. Without
them these tests are skipped. They use the newest version in `/usr/lib/postgresql`; choose another
one with `BACKUP_GUARD_TEST_PGBIN=/usr/lib/postgresql/16/bin`.

The off-site tests need an S3 server:

```bash
docker run -d -p 8333:8333 -v ./demo/s3.demo.json:/etc/s3.json chrislusf/seaweedfs:latest \
  server -s3 -s3.config=/etc/s3.json
export BACKUP_GUARD_TEST_S3_ENDPOINT=http://127.0.0.1:8333
export BACKUP_GUARD_TEST_S3_KEY=demo-access-key BACKUP_GUARD_TEST_S3_SECRET=demo-secret-key
pytest tests/test_remote.py
```

The MySQL and MariaDB tests need two servers. One script starts them in Docker, runs the tests with
the client programs of the version you name, and removes everything again:

```bash
tests/run-mysql.sh mysql:8.4
tests/run-mysql.sh mariadb:11.8
```

To use servers of your own (the tests create and drop databases and accounts there), set
`BACKUP_GUARD_TEST_MYSQL_SOURCE` and `BACKUP_GUARD_TEST_MYSQL_SCRATCH` to
`host=... port=... user=root password=...`.

The Oracle tests need two databases too. A run takes about 20 minutes, because each Data Pump job
needs half a minute or more. Please read the licence that comes with the image first:

```bash
tests/run-oracle.sh gvenzl/oracle-free:23-slim
```

For databases of your own, set `BACKUP_GUARD_TEST_ORACLE_SOURCE` and `BACKUP_GUARD_TEST_ORACLE_SCRATCH`
to `host=... service=... user=system password=...`.

The tests for SQL Server and SAP HANA run in the same way. Their servers are free for testing only, so read the
licenses that the scripts name first. SAP HANA needs about 10 GB of memory:

```bash
ACCEPT_EULA=Y tests/run-sqlserver.sh 2019 2022
AGREE_TO_SAP_LICENSE=yes tests/run-hana.sh
```

They do not run on GitHub, so run them before you change anything in `sqlserver*.py`, `hana*.py` or `shared.py`.

With `BACKUP_GUARD_TEST_ENCRYPTED=1`, all of these run with encrypted backups. Tests that look into the files
themselves are skipped then.

## Rules for changes

- **A backup tool must fail loudly.** Anything unexpected becomes an alert and exit code 1. Never
  report success for something that was not checked.
- **Deleting is the dangerous part.** A change to `retention.py` needs a test for the case that
  worried you, and the test with random histories has to pass.
- **A new kind of backup needs a test that restores it** on a real server.
- Keep the formats standard, so people can restore without this tool.
- Use generated data only in tests, examples and screenshots.

## Making a release

1. Set the version in `src/backup_guard/__init__.py`, and give it a section in `CHANGELOG.md`.
   The address of the package in `README.md` and `docs/restore.md` has the version, too.
2. Rehearse it: push the commit to a branch such as `release/0.6.1`. This runs all tests, builds the
   package, and builds and tries every image, but publishes nothing.
3. Push the tag: `git tag v0.6.1 && git push origin v0.6.1`. Or make a release with a new tag on GitHub, and
   leave its text empty. This does the same again, and then publishes the images on ghcr.io, and the package
   with the release on GitHub.

The package is not on PyPI. To publish the next versions there too, PyPI has to know the workflow once: a
[trusted publisher](https://docs.pypi.org/trusted-publishers/) for the project `backup-guard` with this
repository, the workflow `release.yml` and the environment `pypi`. There is no token to keep. Then set the
repository variable `PUBLISH_TO_PYPI` to `true`.

The list of images is in `docker-bake.hcl` and in `release.yml`.
