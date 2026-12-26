"""Local backups that are encrypted on the disk where they are kept."""

from __future__ import annotations

import gzip
import json
import os
import shutil
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from click.testing import CliRunner
from pydantic import ValidationError

from backup_guard import binlog, crypto, sealed
from backup_guard.backup import BackupError, finish_run, record_file, start_run
from backup_guard.binlog import FORMAT, MAGIC, QUERY, ROTATE, Event, Piece, Position, Series
from backup_guard.binlog_receiver import Writer, tidy
from backup_guard.cli import main
from backup_guard.config import Config, load_config
from backup_guard.crypto import (
    CryptoError,
    DamagedFile,
    NoKey,
    SealedReader,
    generate_key,
    keyring,
    open_file,
    open_unpacked,
)
from backup_guard.cycle import do_encrypt, do_push, not_encrypted
from backup_guard.doctor import _encryption
from backup_guard.manifest import Run, is_good, list_runs
from backup_guard.remote import RemoteStore
from backup_guard.restore import RestoreError, refuse_bad
from backup_guard.sealed import Sealer, add_facts, drop_facts, facts, plain_copy, seal_run
from backup_guard.verify import verify_run
from backup_guard.wal import Archive, check_archive, seal, seal_archive, unpack_segment

from .conftest import CONTENT, make_run
from .test_remote import config as remote_config
from .test_remote import make_run as make_sound_run
from .test_remote import needs_s3, objects, remote  # noqa: F401
from .test_wal import SIZE, SYSTEM, put
from .test_wal import content as segment

pytest.importorskip("pyrage")
NOW = datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def pair(tmp_path) -> tuple[str, Path]:
    """(public key, file with the secret key)"""
    path = tmp_path / "secret.key"
    return generate_key(path), path


def settings(storage: Path, pair, key: bool = True, **more) -> dict:
    encryption = {"recipients": [pair[0]], **more.pop("encryption", {})}
    if key:
        encryption["identity_file"] = str(pair[1])
    backup = {"storage": str(storage), "min_free_space_gb": 0, "encryption": encryption}
    return {"backup": backup, **more}


def config(storage: Path, pair, key: bool = True, **more) -> Config:
    keyring.clear()
    cfg = Config.model_validate(settings(storage, pair, key, **more))
    sealed.prepare(cfg)
    return cfg


def invoke(path: Path, *args: object, code: int = 0) -> str:
    result = CliRunner().invoke(main, ["-q", "-c", str(path), *map(str, args)])
    assert result.exit_code == code, result.output
    return result.output


def write(tmp_path: Path, data: dict) -> Path:
    path = tmp_path / "backup-guard.yml"
    path.write_text(json.dumps(data))
    return path


def spoil(path: Path) -> None:
    raw = path.read_bytes()
    path.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))


def lock(path: Path, public: str) -> Path:
    target = path.with_name(f"{path.name}.age")
    crypto.encrypt_file(path, target, crypto.parse_recipients([public]))
    return target


# --- reading ------------------------------------------------------------------------------------


def test_read_without_writing_anything(tmp_path, pair):
    keyring.clear()
    keyring.use(pair[1])
    plain = tmp_path / "data"
    plain.write_bytes(os.urandom(3_000_000))
    path = lock(plain, pair[0])
    with open_file(path) as fh:
        assert fh.peek(2)[:2] == plain.read_bytes()[:2]
        assert fh.read() == plain.read_bytes()
    with open_file(path) as fh:  # someone who does not want all of it
        assert fh.read(10) == plain.read_bytes()[:10]
    assert sorted(p.name for p in tmp_path.iterdir()) == ["data", "data.age", "secret.key"]


def test_packed_files(tmp_path, pair):
    keyring.use(pair[1])
    path = tmp_path / "x.sql.gz"
    path.write_bytes(gzip.compress(b"one\n") + gzip.compress(b"two\n"))
    for where in (path, lock(path, pair[0])):
        with open_unpacked(where) as fh:
            assert fh.read() == b"one\ntwo\n"


def test_what_can_be_wrong_with_a_file(tmp_path, pair):
    plain = tmp_path / "data"
    plain.write_bytes(os.urandom(200_000))
    path = lock(plain, pair[0])
    raw = path.read_bytes()
    keyring.clear()
    with pytest.raises(NoKey, match="--identity"):
        open_file(path)
    other = tmp_path / "other.key"
    generate_key(other)
    keyring.use(other)
    with pytest.raises(NoKey, match="does not fit"), open_file(path) as fh:
        fh.read()
    keyring.use(tmp_path / "missing.key", pair[1])  # one that fits is enough
    with open_file(path) as fh:
        assert fh.read() == plain.read_bytes()
    for damaged in (raw[:-10], raw[:70_000], raw[:100_000] + raw[100_001:], b"", b"hello"):
        path.write_bytes(damaged)
        with pytest.raises(DamagedFile), open_file(path) as fh:
            fh.read()
        assert issubclass(DamagedFile, EOFError)  # so it counts as damage wherever gzip's does


def test_a_reader_that_goes_away_leaves_no_thread(tmp_path, pair):
    keyring.use(pair[1])
    plain = tmp_path / "data"
    plain.write_bytes(bytes(5_000_000))
    reader = SealedReader(lock(plain, pair[0]))
    assert reader.complaint() is None
    reader.close()
    assert not reader._thread.is_alive()
    reader.close()


# --- settings -----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("more", "message"),
    [
        ({"restore_test": {"target": "host=x"}}, "restore_test.enabled: false"),
        ({"physical": {}}, "physical.restore_test.enabled: false"),
    ],
)
def test_restore_tests_need_the_secret_key(storage, pair, more, message):
    with pytest.raises(ValidationError, match=message):
        config(storage, pair, key=False, **more)
    config(storage, pair, **more)
    for section in more.values():
        section |= (
            {"enabled": False} if "target" in section else {"restore_test": {"enabled": False}}
        )
    config(storage, pair, key=False, **more)


def test_one_set_of_keys_for_both_places(storage, tmp_path, pair):
    other = generate_key(tmp_path / "other.key")
    bucket = {"bucket": "b", "encryption": {"recipients": [other]}}
    with pytest.raises(ValidationError, match="the same public keys"):
        Config.model_validate(settings(storage, pair, remote=bucket))
    bucket["encryption"]["recipients"] = [pair[0]]
    assert config(storage, pair, remote=bucket).offsite_encryption.recipients == [pair[0]]
    assert config(storage, pair, remote={"bucket": "b"}).offsite_encryption.recipients == [pair[0]]


def test_a_secret_key_that_does_not_fit_is_noticed_before_the_backup(storage, tmp_path, pair):
    other = tmp_path / "other.key"
    generate_key(other)
    cfg = config(storage, pair, encryption={"identity_file": str(other)}, key=False)
    with pytest.raises(BackupError, match="does not open"):
        start_run(cfg, "logical", {})
    assert list(storage.iterdir()) == []
    other.unlink()  # a key that is away for a while must not stop the backups
    start_run(cfg, "logical", {})


# --- the files of a backup ----------------------------------------------------------------------


def add(run: Run, name: str = "app.dump", content: bytes = CONTENT, kind: str = "dump") -> None:
    path = run.workplace / name
    path.write_bytes(content)
    record_file(run, path, kind, "app" if kind == "dump" else None, 0.1)


def test_a_new_backup(storage, pair, tmp_path):
    cfg = config(storage, pair)
    run = start_run(cfg, "logical", {"source": "a@b:1/c", "databases": ["app"]})
    add(run)
    add(run, "backup_manifest", b"{}", "backup_manifest")
    finish_run(run)
    assert sorted(p.name for p in run.path.iterdir()) == [
        *("app.dump.age", "backup_manifest", "manifest.json")
    ]
    entry = Run.load(run.path).files[0]
    assert entry["plain"]["size"] == len(CONTENT) and entry["size"] > len(CONTENT)
    assert run.quick_problems() == []
    assert run.data["encryption"] == {"format": "age", "recipients": [pair[0]]}
    with open_file(run.path / entry["name"]) as fh:
        assert fh.read() == CONTENT
    assert (run.path / entry["name"]).stat().st_mode & 0o077 == 0


def test_a_place_of_their_own_for_readable_files(storage, pair, tmp_path):
    work = tmp_path / "ram"
    cfg = config(storage, pair, encryption={"work_dir": str(work)})
    run = start_run(cfg, "logical", {})
    folder = run.workplace
    assert folder.parent == work and folder.stat().st_mode & 0o077 == 0
    add(run)
    add(run, "backup_manifest", b"{}", "backup_manifest")
    assert {p.name for p in run.path.iterdir()} == {
        *("app.dump.age", "backup_manifest", "manifest.json")
    }
    finish_run(run)
    assert list(work.iterdir()) == []

    with plain_copy(run.path / "app.dump.age") as path:
        assert path.read_bytes() == CONTENT and path.is_relative_to(work)
    assert list(work.iterdir()) == []

    old, new = work / ".plain-old", work / ".plain-new"
    for left in (old, new):
        left.mkdir()
        (left / "app.dump").write_bytes(CONTENT)
    for path in (old / "app.dump", old):
        os.utime(path, (time.time() - 100_000,) * 2)
    start_run(cfg, "logical", {})
    assert not old.exists() and new.exists()  # the new one may belong to someone at work


def test_a_killed_backup_leaves_nothing_readable_for_long(storage, pair):
    cfg = config(storage, pair)
    run = start_run(cfg, "logical", {})
    add(run)
    (run.path / "next.dump").write_bytes(CONTENT)
    (run.path / "data").mkdir()
    (run.path / "data" / "base.tar").write_bytes(CONTENT)
    start_run(cfg, "logical", {})
    left = {p.name for p in run.path.rglob("*") if p.is_file()}
    assert left == {"app.dump.age", "manifest.json"}


def test_verify_with_and_without_the_key(storage, pair):
    cfg = config(storage, pair)
    run = make_run(storage, NOW)
    run.data["engine"] = "mysql"
    run.files[0]["plain_size"] = 1
    seal_run(run, sealed.sealer_for(cfg))
    result = verify_run(run)
    assert result["problems"] == ["app.dump.age: is not complete"] and "not_read" not in result
    refuse_bad(run, force=True)
    keyring.clear()
    result = verify_run(run)
    assert result["ok"] and "secret key" in result["not_read"]
    with pytest.raises(RestoreError, match="--identity"):
        refuse_bad(run, force=True)
    path = run.path / "app.dump.age"
    spoil(path)
    assert "checksum does not match" in verify_run(run)["problems"][0]


# --- older backups ------------------------------------------------------------------------------


def test_encrypt_older_backups(storage, pair, tmp_path):
    old, bad, changed = (make_run(storage, NOW - timedelta(days=d)) for d in (1, 2, 3))
    bad.data["status"] = "failed"
    bad.save()
    (changed.path / "app.dump").write_bytes(b"9876543210")
    path = write(tmp_path, settings(storage, pair, source={"host": "localhost"}))
    cfg = load_config(path)
    assert set(not_encrypted(cfg)) == {old.run_id, bad.run_id, changed.run_id}
    assert f"would encrypt {old.run_id}" in invoke(path, "encrypt", "--dry-run", code=1)
    assert (old.path / "app.dump").exists()

    output = invoke(path, "encrypt", code=1)
    assert f"encrypted {old.run_id}: 1 file(s)" in output
    assert f"{bad.run_id}: it is not good" in output
    assert "app.dump: checksum does not match" in output
    assert {p.name for p in old.path.iterdir()} == {"app.dump.age", "manifest.json"}
    assert {p.name for p in changed.path.iterdir()} == {"app.dump", "manifest.json"}
    now = {r.run_id: r for r in list_runs(storage)}[old.run_id]
    assert is_good(now) and now.quick_problems() == []
    assert "(encrypted)" in invoke(path, "list")

    shutil.rmtree(bad.path)
    shutil.rmtree(changed.path)
    assert "nothing to encrypt" in invoke(path, "encrypt")
    assert "no backup" in invoke(path, "encrypt", "2020-01-01T000000Z", code=1)
    assert not_encrypted(cfg) == []


def test_encrypting_can_be_interrupted_anywhere(storage, pair, monkeypatch):
    cfg = config(storage, pair)
    run = make_run(storage, NOW)
    sealer = sealed.sealer_for(cfg)

    def stop(*_args, **_kwargs):
        raise KeyboardInterrupt

    with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr(Run, "save", stop)
        seal_run(run, sealer)
    run = Run.load(run.path)
    assert run.files[0]["name"] == "app.dump" and run.quick_problems() == []

    with monkeypatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr(sealed, "fsync_path", lambda path: stop() if path == run.path else None)
        seal_run(run, sealer)
    run = Run.load(run.path)
    assert run.files[0]["name"] == "app.dump.age" and (run.path / "app.dump").exists()
    cfg.source.host = "localhost"
    assert not_encrypted(cfg) == [run.run_id]  # it can still be read, so it is not over
    done, problems = do_encrypt(cfg)
    assert len(done) == 1 and not problems and not_encrypted(cfg) == []
    assert not (run.path / "app.dump").exists()
    with open_file(run.path / "app.dump.age") as fh:
        assert fh.read() == CONTENT


def test_encrypt_needs_the_setting(storage, tmp_path):
    path = write(tmp_path, {"backup": {"storage": str(storage)}})
    if not load_config(path).backup.encryption:
        assert "not configured" in invoke(path, "encrypt", code=2)


# --- by hand ------------------------------------------------------------------------------------


def test_decrypt_one_file(tmp_path, pair, storage):
    plain = tmp_path / "notes.sql"
    plain.write_bytes(CONTENT)
    path = lock(plain, pair[0])
    nowhere = tmp_path / "none.yml"
    out = tmp_path / "out.sql"
    keyring.clear()
    assert "--identity" in invoke(nowhere, "decrypt", path, "-o", out, code=1)
    assert not out.exists()
    invoke(nowhere, "decrypt", path, "-o", out, "--identity", pair[1])
    assert out.read_bytes() == CONTENT
    assert "already exists" in invoke(nowhere, "decrypt", path, "-o", out, code=1)
    assert "not encrypted" in invoke(nowhere, "decrypt", plain, "-o", tmp_path / "x", code=2)
    keyring.clear()  # the config names the key as well
    given = write(tmp_path, settings(storage, pair))
    assert invoke(given, "decrypt", path, "-o", "-") == CONTENT.decode()
    path.write_bytes(path.read_bytes()[:-3])
    assert "cannot decrypt" in invoke(given, "decrypt", path, "-o", tmp_path / "x", code=1)
    assert not (tmp_path / "x").exists()


@pytest.mark.skipif(not shutil.which("age"), reason="the age program is not installed")
def test_the_age_program_reads_local_backups(storage, pair):
    import subprocess

    cfg = config(storage, pair)
    run = make_run(storage, NOW)
    seal_run(run, sealed.sealer_for(cfg))
    command = ["age", "-d", "-i", pair[1], run.path / "app.dump.age"]
    assert subprocess.run(command, capture_output=True, check=True).stdout == CONTENT


# --- doctor -------------------------------------------------------------------------------------


def test_doctor(storage, pair, tmp_path):
    def look(cfg: Config) -> tuple[str, str]:
        found = _encryption(cfg)
        return (
            "\n".join(text for ok, text in found if ok),
            "\n".join(text for ok, text in found if not ok),
        )

    good, bad = look(config(storage, pair))
    assert "for 1 key(s)" in good and "only one secret key" in good and not bad
    second = generate_key(tmp_path / "second.key")
    cfg = config(storage, pair, key=False, encryption={"recipients": [pair[0], second]})
    good, bad = look(cfg)
    assert "for 2 key(s)" in good and "never tested" in good and not bad

    make_run(storage, NOW)
    inside = storage / "secret.key"
    shutil.copy(pair[1], inside)
    inside.chmod(0o644)
    cfg = config(
        storage,
        pair,
        key=False,
        encryption={"identity_file": str(inside)},
        source={"host": "localhost"},
    )
    _, bad = look(cfg)
    assert "other users can read" in bad and "kept with the backups" in bad
    assert "backup-guard encrypt" in bad
    inside.unlink()
    assert "cannot read the identity file" in look(cfg)[1]


# --- WAL ----------------------------------------------------------------------------------------


@pytest.fixture
def wal_folder(tmp_path) -> Path:
    folder = tmp_path / "wal" / SYSTEM
    (folder / "incoming").mkdir(parents=True)
    return folder


def test_segments_are_encrypted_on_their_way_into_the_archive(wal_folder, storage, pair):
    sealer = sealed.sealer_for(config(storage, pair))
    for number in (1, 2, 3):
        put(wal_folder / "incoming", number)
    put(wal_folder, 0)  # from before
    done, problems = seal(wal_folder, sealer)
    names = [f"0000000100000000{n:08X}.gz" for n in range(4)]
    assert [p.name for p in done] == [f"{names[1]}.age", f"{names[2]}.age"] and not problems
    assert [p.name for p in (wal_folder / "incoming").iterdir()] == [names[3]]
    archive = Archive(wal_folder)
    chain = archive.chain(1, 0)
    assert len(chain) == 4 and not chain.missing and archive.size == SIZE
    assert check_archive(wal_folder) == []

    assert seal_archive(wal_folder, sealer) == 1 and seal_archive(wal_folder, sealer) == 0
    assert not list(wal_folder.glob("*.gz"))
    target = wal_folder / "unpacked"
    unpack_segment(wal_folder / f"{names[0]}.age", target)
    assert target.read_bytes() == segment(0)


def test_the_archive_without_the_key(wal_folder, storage, pair):
    sealer = sealed.sealer_for(config(storage, pair))
    for number in range(4):
        put(wal_folder, number)
    seal_archive(wal_folder, sealer)
    keyring.clear()
    archive = Archive(wal_folder)
    assert archive.size == SIZE and len(archive.chain(1, 0)) == 4
    assert check_archive(wal_folder) == []
    victim = wal_folder / f"{'0' * 7}1{'0' * 15}2.gz.age"
    spoil(victim)
    assert "checksum does not match" in check_archive(wal_folder)[0]
    assert Archive(wal_folder).chain(1, 0).missing == victim.name.removesuffix(".gz.age")


def test_facts_about_files(tmp_path):
    folder = tmp_path / "log"
    folder.mkdir()
    assert facts(folder / "a.gz.age") == {}
    add_facts(folder, "a.gz.age", length=1)
    add_facts(folder, "b.gz.age", length=2)
    with (folder / sealed.FACTS).open("a") as fh:
        fh.write('{"name": "c.gz.age", "len')  # cut off by a crash
    add_facts(folder, "d.gz.age", length=4)
    assert facts(folder / "a.gz.age")["length"] == 1
    assert facts(folder / "d.gz.age")["length"] == 4 and facts(folder / "c.gz.age") == {}
    drop_facts(folder, ["a.gz.age", "x"])
    assert facts(folder / "a.gz.age") == {} and facts(folder / "b.gz.age")["length"] == 2


# --- the binary log -----------------------------------------------------------------------------


def event(kind: int, body: bytes = b"", timestamp: int = 1_800_000_000) -> bytes:
    checksum = kind == FORMAT
    return Event(kind, timestamp, 1, 0, 0, body).packed(checksum)


HEAD = event(FORMAT, bytes(56) + b"\x00")  # no checksums after it


def test_pieces_are_encrypted_when_they_are_packed(tmp_path, storage, pair):
    sealer = sealed.sealer_for(config(storage, pair))
    folder = tmp_path / "20270115T080000Z"
    writer = Writer(folder, 1, sealer)
    writer.go_on(Position.of("log.000001", 4))
    writer.add(HEAD)
    writer.add(event(QUERY, b"one"))
    writer.pack()
    writer.add(event(QUERY, b"two"))
    writer.pack()
    writer.begin("log.000002")  # the server crashed, so the file before has no last event
    writer.add(HEAD)
    writer.add(event(ROTATE, timestamp=1_800_000_500))
    writer.pack()
    end = 4 + len(HEAD) + 2 * len(event(QUERY, b"one"))
    assert sorted(p.name for p in folder.iterdir() if p.suffix == ".age") == [
        "log.000001.000000000004.gz.age",
        f"log.000001.{4 + len(HEAD) + len(event(QUERY, b'one')):012d}.gz.age",
        f"log.000001.{end:012d}.gz.age",
        "log.000002.000000000004.gz.age",
    ]
    assert not list(folder.glob("*.gz")) and not list(folder.glob("*.part"))

    def look() -> None:
        series = Series(folder)
        assert series.hole() is None and series.created(1) == 1_800_000_000
        assert series.pieces[1].end == end and series.pieces[2].length == 0
        assert series.last.facts["last"] == ROTATE
        assert series.last.facts["last_at"] == 1_800_000_500

    look()
    for piece in Series(folder).pieces:  # what was written down is what is in it
        noted = {k: v for k, v in piece.facts.items() if k not in ("name", "sha256")}
        assert noted == piece.look()
    bodies = [e.body for e in Series(folder).events(Position.of("log.000001", 4))]
    assert bodies[1:3] == [b"one", b"two"]

    keyring.clear()
    look()  # the receiver goes on without the secret key
    with pytest.raises(NoKey):
        list(Series(folder).events(Position.of("log.000001", 4)))


def test_encrypt_an_older_binary_log(tmp_path, storage, pair):
    folder = tmp_path / "abcdefabcdef"
    run = folder / "20270115T080000Z"
    writer = Writer(run, 1)
    folder.mkdir()
    writer.go_on(Position.of("log.000001", 4))
    writer.add(HEAD)
    writer.pack()
    writer.add(event(QUERY, b"two"))
    writer.close()  # killed: a readable part is left
    sealer = sealed.sealer_for(config(storage, pair))
    assert binlog.unsealed(folder) == 1 and binlog.seal_archive(folder, sealer) == 1
    assert binlog.unsealed(folder) == 0
    tidy(folder, 1, sealer)
    pieces = Series(run).pieces
    assert [p.path.name.endswith(".gz.age") for p in pieces] == [True, True]
    assert binlog.check_archive(folder) == []
    assert gzip.decompress(b"".join(open_file(p.path).read() for p in pieces)) == (
        MAGIC + HEAD + event(QUERY, b"two")
    )

    keyring.clear()
    assert binlog.check_archive(folder) == []
    path = pieces[1].path
    spoil(path)
    assert "checksum does not match" in binlog.check_archive(folder)[0]
    assert Series(run).hole() == str(Position.of("log.000001", pieces[1].start))
    assert Piece.of(path) is not None


# --- off-site -----------------------------------------------------------------------------------


@needs_s3
def test_encrypted_files_go_off_site_as_they_are(storage, tmp_path, remote, pair):  # noqa: F811
    remote_config(tmp_path / "unused", remote)  # makes the bucket
    cfg = config(storage, pair, remote=remote)
    old, run = (
        make_sound_run(storage, datetime.now(timezone.utc) - timedelta(hours=h)) for h in (2, 1)
    )
    seal_run(run, sealed.sealer_for(cfg))
    before = (run.path / "app.dump.age").read_bytes()
    assert do_push(cfg)[0].ok
    store = RemoteStore(cfg)
    names = sorted(objects(store))
    assert names == sorted(
        f"{r.run_id}/{name}"
        for r in (old, run)
        for name in ("app.dump.age", "manifest.json", "run-manifest.json.age")
    )
    keyring.clear()
    store.cfg.backup.encryption.identity_file = None
    with pytest.raises(NoKey, match="--identity"):
        store.fetch(run.run_id, tmp_path / "out")
    fetched = store.fetch(run.run_id, tmp_path / "out", pair[1])
    assert (fetched.path / "app.dump.age").read_bytes() == before and is_good(fetched)
    # What was not encrypted here comes back as it was.
    fetched = store.fetch(old.run_id, tmp_path / "out", pair[1])
    assert (fetched.path / "app.dump").read_bytes() == CONTENT and is_good(fetched)


def test_encrypting_takes_the_key_of_the_config(storage, pair):
    cfg = config(storage, pair, source={"host": "localhost"})
    make_run(storage, NOW)
    done, problems = do_encrypt(cfg)
    assert len(done) == 1 and not problems
    with pytest.raises(CryptoError, match="public key"):
        Sealer(cfg.backup.encryption.model_copy(update={"recipients": ["AGE-SECRET-KEY-1"]}))
