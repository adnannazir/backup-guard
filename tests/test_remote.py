"""Off-site copies against a real S3-compatible server.

Set BACKUP_GUARD_TEST_S3_ENDPOINT, BACKUP_GUARD_TEST_S3_KEY and BACKUP_GUARD_TEST_S3_SECRET, for
example for a throw-away MinIO container. Every test uses a bucket prefix of its own.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from backup_guard.config import Config, ConfigError
from backup_guard.crypto import CryptoError
from backup_guard.cycle import do_push, do_remote_prune, do_remote_test
from backup_guard.manifest import Run, is_good, list_runs, utcnow
from backup_guard.remote import RemoteError, RemoteStore, source_id
from backup_guard.status import check_health

from .conftest import make_run as make_fake_run
from .test_integration import dump_of, invoke, make_config, write_config

ENDPOINT = os.environ.get("BACKUP_GUARD_TEST_S3_ENDPOINT")
BUCKET = "backup-guard-tests"
needs_s3 = pytest.mark.skipif(not ENDPOINT, reason="BACKUP_GUARD_TEST_S3_ENDPOINT is not set")

pyrage = pytest.importorskip("pyrage")


@pytest.fixture
def keys(tmp_path):
    """An age key pair: (public key, file with the secret key)."""
    identity = pyrage.x25519.Identity.generate()
    path = tmp_path / "secret.key"
    path.write_text(f"# created for a test\n{identity}\n")
    path.chmod(0o600)
    return str(identity.to_public()), path


@pytest.fixture
def remote(monkeypatch):
    monkeypatch.setenv("S3_KEY", os.environ["BACKUP_GUARD_TEST_S3_KEY"])
    monkeypatch.setenv("S3_SECRET", os.environ["BACKUP_GUARD_TEST_S3_SECRET"])
    return {
        "bucket": BUCKET,
        "prefix": f"test/{uuid.uuid4().hex}",
        "endpoint_url": ENDPOINT,
        "region": "us-east-1",
        "access_key_env": "S3_KEY",
        "secret_key_env": "S3_SECRET",
        "path_style": True,
    }


def config(storage, remote, **extra) -> Config:
    cfg = Config.model_validate({"backup": {"storage": str(storage)}, "remote": remote, **extra})
    store = RemoteStore(cfg)
    if BUCKET not in {b["Name"] for b in store.client.list_buckets()["Buckets"]}:
        try:
            store.client.create_bucket(Bucket=BUCKET)
        except store.client.exceptions.BucketAlreadyOwnedByYou:  # made by a parallel test
            pass
    return cfg


def make_run(*args, **kwargs) -> Run:
    """A fake run whose file is not claimed to be a pg_dump archive."""
    run = make_fake_run(*args, **kwargs)
    run.files[0]["kind"] = "file"
    run.save()
    return run


def objects(store: RemoteStore) -> dict[str, int]:
    return {o["Key"].removeprefix(store.prefix + "/"): o["Size"] for o in store._objects()}


def now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


@needs_s3
@pytest.mark.usefixtures("plain_files")
def test_encrypted_round_trip(storage, tmp_path, remote, keys):
    public, secret = keys
    cfg = config(storage, {**remote, "encryption": {"recipients": [public]}})
    run = make_run(storage, now())
    event, listing = do_push(cfg)
    assert event.ok, event.details
    assert [r.run_id for r in listing.runs] == [run.run_id]

    store = RemoteStore(cfg)
    names = {k.split("/")[1] for k in objects(store)}
    assert names == {"manifest.json", "run-manifest.json.age", "app.dump.age"}
    # nothing readable: neither the data nor the name of the server
    for name in names:
        key = store._key(run.run_id, name)
        body = store.client.get_object(Bucket=BUCKET, Key=key)["Body"].read()
        assert b"0123456789" not in body and b"localhost" not in body
        assert name == "manifest.json" or body.startswith(b"age-encryption.org/v1")

    with pytest.raises(CryptoError, match="--identity"):
        store.fetch(run.run_id, tmp_path / "out")
    other = tmp_path / "other.key"
    other.write_text(str(pyrage.x25519.Identity.generate()))
    with pytest.raises(CryptoError, match="cannot decrypt"):
        store.fetch(run.run_id, tmp_path / "out", other)
    assert list((tmp_path / "out").iterdir()) == []

    fetched = store.fetch(run.run_id, tmp_path / "out", secret)
    assert is_good(fetched)
    assert (fetched.path / "app.dump").read_bytes() == b"0123456789"
    assert store.check_contents(listing.runs[0]) == []
    assert not list(storage.glob(".upload-*"))


@needs_s3
def test_the_age_program_can_read_the_files(storage, tmp_path, remote, keys):
    """Nobody should need this tool to get their data back."""
    age = shutil.which("age")
    if not age:
        pytest.skip("the age program is not installed")
    public, secret = keys
    cfg = config(storage, {**remote, "encryption": {"recipients": [public]}})
    run = make_run(storage, now())
    assert do_push(cfg)[0].ok
    store = RemoteStore(cfg)
    sealed = tmp_path / "app.dump.age"
    store.client.download_file(BUCKET, store._key(run.run_id, "app.dump.age"), str(sealed))
    done = subprocess.run([age, "-d", "-i", secret, sealed], capture_output=True, check=True)
    assert done.stdout == b"0123456789"


@needs_s3
def test_ssh_keys_work(storage, tmp_path, remote):
    if not shutil.which("ssh-keygen"):
        pytest.skip("no ssh-keygen")
    key = tmp_path / "id"
    subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", key], check=True)
    recipients = {"recipients_file": str(key) + ".pub"}
    cfg = config(storage, {**remote, "encryption": recipients})
    run = make_run(storage, now())
    event, _ = do_push(cfg)
    assert event.ok, event.details
    assert is_good(RemoteStore(cfg).fetch(run.run_id, tmp_path / "out", key))


@needs_s3
def test_plain_copies_and_only_what_is_new(storage, tmp_path, remote):
    cfg = config(storage, remote)
    make_run(storage, now() - timedelta(days=1))
    make_run(storage, now() - timedelta(hours=1), status="failed", verify_ok=None)
    make_run(storage, now() - timedelta(minutes=30), restore_ok=False)
    assert do_push(cfg)[0].title == "1 backup(s) copied off-site"
    new = make_run(storage, now())
    assert do_push(cfg)[0].details[0].startswith(new.run_id)
    assert do_push(cfg)[0].title == "everything is off-site"
    assert is_good(RemoteStore(cfg).fetch(new.run_id, tmp_path / "out"))


@needs_s3
def test_a_damaged_local_file_is_not_copied(storage, remote, keys):
    for encryption in ({}, {"encryption": {"recipients": [keys[0]]}}):
        cfg = config(storage, {**remote, **encryption})
        run = make_run(storage, now() - timedelta(minutes=len(encryption)))
        (run.path / "app.dump").write_bytes(b"9999999999")  # same size
        event, _ = do_push(cfg)
        assert not event.ok and "does not match its checksum" in event.details[-1]
        assert RemoteStore(cfg).list().runs == []  # no manifest, so it does not count
        shutil.rmtree(run.path)


@needs_s3
@pytest.mark.usefixtures("plain_files")
def test_damage_off_site_is_noticed(storage, tmp_path, remote):
    cfg = config(storage, remote)
    run = make_run(storage, now())
    do_push(cfg)
    store = RemoteStore(cfg)
    key = store._key(run.run_id, "app.dump")

    store.client.put_object(Bucket=BUCKET, Key=key, Body=b"9876543210")  # same size
    problems = store.check_contents(store.list().runs[0])
    assert problems and "does not match" in problems[0]
    with pytest.raises(RemoteError, match="does not match"):
        store.fetch(run.run_id, tmp_path / "out")

    store.client.put_object(Bucket=BUCKET, Key=key, Body=b"short")
    assert not is_good(store.list().runs[0])
    assert do_push(cfg)[0].ok  # so it is copied again
    assert is_good(RemoteStore(cfg).list().runs[0])


@needs_s3
def test_a_hostile_manifest_cannot_write_elsewhere(storage, tmp_path, remote):
    cfg = config(storage, remote)
    run = make_run(storage, now())
    do_push(cfg)
    store = RemoteStore(cfg)
    data = store._read_manifest(run.run_id)
    data["files"][0]["plain"] = "../../evil"
    store.client.put_object(
        Bucket=BUCKET, Key=store._key(run.run_id, "manifest.json"), Body=json.dumps(data).encode()
    )
    with pytest.raises(RemoteError, match="unsafe file name"):
        store.fetch(run.run_id, tmp_path / "out")
    assert store.list().runs[0].status == "unreadable"


@needs_s3
def test_remote_prune(storage, remote):
    retention = {"daily": 2, "weekly": 0, "monthly": 0}
    cfg = config(storage, {**remote, "retention": retention})
    runs = [make_run(storage, now() - timedelta(days=d)) for d in range(4)]
    assert do_push(cfg)[0].ok
    store = RemoteStore(cfg)
    # another server and an old unfinished upload share the prefix
    other = config(storage, remote, source={"host": "db2"})
    foreign = make_run(storage, now() - timedelta(days=9), source="postgres@db2:5432/postgres")
    assert do_push(other)[0].ok
    store.client.put_object(
        Bucket=BUCKET, Key=store._key("2026-01-01T000000Z", "app.dump"), Body=b"x"
    )

    would, _, _ = do_remote_prune(cfg, dry_run=True)
    assert len(store.list().runs) == 4
    deleted, paused, errors = do_remote_prune(cfg)
    assert sorted(deleted) == sorted(would) == sorted(r.run_id for r in runs[2:])
    assert not paused and not errors
    left = {k.split("/")[0] for k in objects(store)}
    # the unfinished upload is recent (by upload time), so it stays for now
    assert left == {runs[0].run_id, runs[1].run_id, foreign.run_id, "2026-01-01T000000Z"}

    listing = store.list()
    gone, _, _ = store.prune(listing, utcnow() + timedelta(days=8))
    assert "2026-01-01T000000Z" in gone


@needs_s3
def test_remote_problems_show_in_health_and_do_not_crash(storage, remote):
    cfg = config(storage, remote)
    make_run(storage, now() - timedelta(hours=3))
    assert any("off-site" in p for p in check_health(cfg).problems)
    assert do_push(cfg)[0].ok
    assert check_health(cfg).ok, check_health(cfg).problems
    later = check_health(cfg, now=now() + timedelta(days=2))
    assert any("newest off-site copy is" in p for p in later.problems)

    cfg.remote.endpoint_url = "http://127.0.0.1:9"
    cfg.remote.bucket = "elsewhere"
    event, _ = do_push(cfg)
    assert not event.ok and event.title == "off-site copy failed"


@needs_s3
def test_wrong_keys_do_not_leak(storage, remote, monkeypatch):
    cfg = config(storage, remote)
    make_run(storage, now())
    monkeypatch.setenv("S3_SECRET", "wrong-secret-value")
    event, _ = do_push(cfg)
    assert not event.ok
    assert "wrong-secret-value" not in event.text()


@needs_s3
@pytest.mark.integration
def test_disaster_recovery_from_the_bucket(tmp_path, source, scratch, shop, remote, keys):
    """The backup server is gone. All that is left is the bucket and the secret key."""
    public, secret = keys
    encryption = {"recipients": [public], "identity_file": str(secret)}
    cfg = make_config(
        tmp_path,
        source,
        scratch,
        remote={**remote, "encryption": encryption, "restore_test_every": "1w"},
        physical={"checkpoint": "fast", "compress": 1},
    )
    config(tmp_path / "unused", remote)  # makes the bucket
    path = write_config(tmp_path, cfg)
    output = invoke(path, "run")
    assert "2 backup(s) copied off-site" in output
    assert output.count("fetched, restored and checked") == 2, output

    runs = {r.type: r for r in list_runs(tmp_path / "backups")}
    count = dump_of(runs["logical"])["table_rows"]["public.notes"]
    shutil.rmtree(tmp_path / "backups")

    out = tmp_path / "recovered"
    invoke(path, "fetch", "-o", str(out), "--identity", str(secret))
    invoke(path, "fetch", runs["physical"].run_id, "-o", str(out), "--identity", str(secret))
    folder = out / runs["logical"].run_id
    name = f"recovered_{uuid.uuid4().hex[:8]}"
    # no config file from here on
    output = invoke(
        tmp_path / "none.yml",
        *("restore", "--from", str(folder), "-d", "shop", "--to", scratch.dsn, "--as", name),
    )
    assert "exact match" in output
    try:
        with scratch.connect(name) as conn:
            assert conn.execute("select count(*) from notes").fetchone()[0] == count
    finally:
        with scratch.connect() as conn:
            conn.execute(f"drop database {name}")
    invoke(
        tmp_path / "none.yml",
        *("restore-cluster", "--from", str(out / runs["physical"].run_id)),
        *("-D", str(tmp_path / "cluster")),
    )
    assert (tmp_path / "cluster" / "PG_VERSION").exists()


@needs_s3
@pytest.mark.integration
@pytest.mark.usefixtures("plain_files")
def test_remote_restore_test_needs_the_secret_key(tmp_path, source, scratch, shop, remote, keys):
    cfg = make_config(
        tmp_path, source, scratch, remote={**remote, "encryption": {"recipients": [keys[0]]}}
    )
    config(tmp_path / "unused", remote)
    invoke(write_config(tmp_path, cfg), "backup")
    assert do_push(cfg)[0].ok
    event = do_remote_test(cfg, "logical")
    assert not event.ok and "--identity" in event.details[0]


# --- without a server ---------------------------------------------------------------------------


def test_settings_are_checked():
    def parse(**remote):
        remote = {"bucket": "b", **remote}
        return Config.model_validate({"backup": {"storage": "/x"}, "remote": remote})

    with pytest.raises(ValueError, match="both access_key_env and secret_key_env"):
        parse(access_key_env="A")
    with pytest.raises(ValueError, match="needs recipients"):
        parse(encryption={})
    cfg = parse(encryption={"recipients_file": "/does/not/exist"})
    with pytest.raises(ConfigError, match="cannot read"):
        cfg.remote.encryption.all_recipients()


def test_a_secret_key_is_refused_as_recipient():
    from backup_guard.crypto import parse_recipients

    secret = str(pyrage.x25519.Identity.generate())
    with pytest.raises(CryptoError) as err:
        parse_recipients([secret])
    assert "secret key" in str(err.value) and secret not in str(err.value)
    with pytest.raises(CryptoError, match="not a valid"):
        parse_recipients(["age1nonsense"])
    with pytest.raises(CryptoError, match="no recipients"):
        parse_recipients([])


def test_truncated_age_file_is_refused(tmp_path, keys):
    from backup_guard.crypto import decrypt_file, encrypt_file, load_identities, parse_recipients

    plain, sealed = tmp_path / "plain", tmp_path / "sealed"
    plain.write_bytes(os.urandom(300_000))
    encrypt_file(plain, sealed, parse_recipients([keys[0]]))
    for size in (sealed.stat().st_size - 1, 65536 * 2 + 200):
        cut = tmp_path / "cut"
        cut.write_bytes(sealed.read_bytes()[:size])
        with pytest.raises(CryptoError):
            decrypt_file(cut, tmp_path / "out", load_identities(keys[1]))
        assert not (tmp_path / "out").exists()


def test_the_bucket_does_not_name_the_server():
    assert re.fullmatch(r"server-[0-9a-f]{12}", source_id("db.example.com:5432"))
    assert Run is not None


def test_keygen(tmp_path):
    from click.testing import CliRunner

    from backup_guard.cli import main
    from backup_guard.crypto import is_exposed, load_identities, parse_recipients

    path = tmp_path / "new.key"
    result = CliRunner().invoke(main, ["keygen", "-o", str(path)])
    public = result.output.strip()
    assert parse_recipients([public]) and not is_exposed(path)
    assert str(load_identities(path)[0].to_public()) == public
    before = path.read_text()
    assert CliRunner().invoke(main, ["keygen", "-o", str(path)]).exit_code == 1
    assert path.read_text() == before
