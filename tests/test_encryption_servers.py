"""Encrypted local backups of a real PostgreSQL server, from the backup to the restore."""

from __future__ import annotations

import time
from pathlib import Path

import pytest

from backup_guard import physical, sealed
from backup_guard.config import Config
from backup_guard.crypto import generate_key, keyring
from backup_guard.cycle import do_cycle, do_encrypt, do_restore_test
from backup_guard.manifest import list_runs
from backup_guard.pgtools import identify_system, source_endpoint
from backup_guard.physical import ArchiveError, run_physical_backup
from backup_guard.postgres import Postgres
from backup_guard.recovery import READABLE_WAL
from backup_guard.recovery_test import run_recovery_test
from backup_guard.verify import verify_run
from backup_guard.wal import Archive, archive_folder, check_archive

from .conftest import files_with
from .test_integration import invoke, make_config, run_backup, write_config
from .test_recovery import alone, arrived, ask, receiver, started  # noqa: F401

pytest.importorskip("pyrage")
pytestmark = pytest.mark.integration
WORD = b"Zebra-crossing-4711"


@pytest.fixture
def key(tmp_path) -> Path:
    keyring.clear()
    path = tmp_path / "secret.key"
    path.with_suffix(".pub").write_text(generate_key(path))
    return path


def encryption(key: Path, with_key: bool = True, **more) -> dict:
    found = {"recipients_file": str(key.with_suffix(".pub")), **more}
    return found | ({"identity_file": str(key)} if with_key else {})


@pytest.fixture
def words(source, shop):
    """The database has a word in it that is easy to find in a file."""
    with source.connect(shop) as conn:
        conn.execute(
            "create table words as select g id, %s::text word from generate_series(1, 2000) g",
            (WORD.decode(),),
        )
        conn.execute("analyze words")
    return shop


def test_nothing_readable_is_left(tmp_path, source, scratch, words, key):
    plain = make_config(tmp_path / "plain", source, scratch, backup={"compress": 0})
    if not plain.backup.encryption:  # the word can be found when nothing is encrypted
        run_backup(plain)
        assert any("shop.dump" in name for name in files_with(tmp_path / "plain", WORD))

    work, copies = tmp_path / "ram", tmp_path / "copies"
    cfg = make_config(
        tmp_path,
        source,
        scratch,
        backup={"compress": 0, "encryption": encryption(key, work_dir=str(work))},
        physical={
            "compress": 0,
            "checkpoint": "fast",
            "restore_test": {"work_dir": str(copies)},
        },
    )
    event = do_cycle(cfg)
    assert event.ok, event.text()
    assert "restored and checked" in event.text()
    runs = {r.type: r for r in list_runs(cfg.backup.storage)}
    names = {p.name for p in runs["physical"].path.iterdir()}
    assert {"base.tar.age", "pg_wal.tar.age", "backup_manifest"} <= names
    assert files_with(cfg.backup.storage, WORD) == []
    assert list(work.iterdir()) == [] and list(copies.iterdir()) == []

    path = write_config(tmp_path, cfg)
    assert "ok" in invoke(path, "verify", "--all")
    for number, jobs in enumerate((1, 3)):
        name = f"words_back_{number}"
        output = invoke(path, "restore", "-d", words, "--to", scratch.dsn, "--as", name, "-j", jobs)
        assert "exact match" in output
        with scratch.connect() as conn:
            conn.execute(f"drop database {name}")
    assert files_with(cfg.backup.storage, WORD) == [] and list(work.iterdir()) == []


def test_a_server_that_cannot_read_its_backups(tmp_path, source, scratch, words, key, monkeypatch):
    cfg = make_config(
        tmp_path,
        source,
        scratch,
        backup={"encryption": encryption(key, with_key=False)},
        restore_test={"enabled": False},
        physical={"checkpoint": "fast", "restore_test": {"enabled": False}},
    )
    keyring.clear()
    event = do_cycle(cfg)
    assert event.ok, event.text()
    runs = {r.type: r for r in list_runs(cfg.backup.storage)}
    for run in runs.values():
        assert run.verified and "secret key" in run.data["verify"]["not_read"]
    assert files_with(cfg.backup.storage, WORD) == []
    event = do_restore_test(cfg, kind="physical")
    assert not event.ok and event.title == "restore test could not run"
    assert list_runs(cfg.backup.storage)[-1].restore_test is None  # which is not a failure

    # What is wrong with a file has to be found before it is encrypted.
    dump = Postgres.dump_database

    def cut_off(self, server, database, out, cfg):
        info = dump(self, server, database, out, cfg)
        out.write_bytes(out.read_bytes()[:300])
        return info

    with monkeypatch.context() as patch:
        patch.setattr(Postgres, "dump_database", cut_off)
        run = run_backup(cfg)
    assert not run.ok and "pg_restore cannot read it" in run.data["errors"][0]

    def damaged(*_args):
        raise ArchiveError("damaged")

    with monkeypatch.context() as patch:
        patch.setattr(physical, "check_cluster", damaged)
        run = run_physical_backup(cfg)
    assert run.data["errors"] == ["damaged"]

    # Elsewhere, with the secret key, everything can be restored, without the config.
    nowhere, new = tmp_path / "none.yml", tmp_path / "cluster"
    logical = ("restore", "--from", runs["logical"].path, "-d", words, "--to", scratch.dsn)
    whole = ("restore-cluster", "--from", runs["physical"].path, "-D", new)
    for command in (logical + ("--as", "words_there"), whole):
        keyring.clear()
        assert "--identity" in invoke(nowhere, *command, code=1)
        invoke(nowhere, *command, "--identity", key)
    assert WORD in b"".join(p.read_bytes() for p in new.rglob("*") if p.is_file())
    with scratch.connect("words_there") as conn:
        assert conn.execute("select count(*) from words").fetchone()[0] == 2000
    with scratch.connect() as conn:
        conn.execute("drop database words_there")


@pytest.mark.usefixtures("plain_files")
def test_encryption_turned_on_later(tmp_path, alone, key):  # noqa: F811
    """A backup and WAL that are readable, then encrypted ones, then all of it recovered."""
    server = alone
    plain = make_config(
        tmp_path,
        server,
        server,
        ("postgres",),
        physical={"checkpoint": "fast", "compress": 1, "wal": {}},
        restore_test={"allow_same_server": True},
    )
    data = plain.model_dump(mode="json", exclude_none=True)
    data["backup"]["encryption"] = encryption(key)
    cfg = Config.model_validate(data)
    path = write_config(tmp_path, cfg)
    folder = archive_folder(cfg.backup.storage, identify_system(source_endpoint(cfg.source))[0])

    def write(number: int) -> None:
        with server.connect() as conn:
            conn.execute("create table if not exists words (id int, word text)")
            conn.execute(
                "insert into words select %s, %s from generate_series(1, 5000)",
                (number, WORD.decode()),
            )

    with receiver(plain):
        arrived(plain, server)
        run = run_physical_backup(plain)
        assert run.ok
        write(1)
        arrived(plain, server)
    keyring.clear()
    with receiver(cfg):
        write(2)
        with server.connect() as conn:
            moment = conn.execute("select clock_timestamp()").fetchone()[0]
        time.sleep(0.1)
        write(3)
        arrived(cfg, server)
        deadline = time.monotonic() + 30
        while not list(folder.glob("*.gz.age")):
            assert time.monotonic() < deadline
            time.sleep(0.1)
        if not plain.backup.encryption:
            assert list(folder.glob("*.gz"))
            done, problems = do_encrypt(cfg)
            assert not problems and any(line.startswith("wal: ") for line in done)
        assert not list(folder.glob("*.gz")) and check_archive(folder) == []
        assert {Path(n).parent.name for n in files_with(cfg.backup.storage, WORD)} <= {"incoming"}

        result = run_recovery_test(cfg, list_runs(cfg.backup.storage)[0])
        assert result["ok"], result

    keyring.clear()
    assert Archive(folder).size == 2**20  # known without the key
    for name, goal, count in (
        ("time", ["--to-time", moment.isoformat()], 10000),
        ("latest", ["--to-latest"], 15000),
    ):
        keyring.clear()
        new = tmp_path / name
        output = invoke(path, "restore-cluster", "-D", new, *goal)
        assert READABLE_WAL in output and "Delete that" in output
        assert list((new / READABLE_WAL).glob("*.gz"))
        with started(new) as copy:
            assert ask(server, copy, "select count(*) from words") == (count,)

    # The segments after the goal are not needed, so they are not decrypted either.
    first = [len(list((tmp_path / n / READABLE_WAL).iterdir())) for n in ("time", "latest")]
    assert first[0] <= first[1]


def test_the_wal_without_the_key(tmp_path, alone, key):  # noqa: F811
    """The receiver goes on after a restart, and damage is found, with only the public key."""
    server = alone
    cfg = make_config(
        tmp_path,
        server,
        server,
        ("postgres",),
        backup={"encryption": encryption(key, with_key=False)},
        restore_test={"enabled": False},
        physical={
            "checkpoint": "fast",
            "wal": {},
            "restore_test": {"enabled": False},
        },
    )
    keyring.clear()
    for _ in range(2):
        with receiver(cfg), server.connect() as conn:
            arrived(cfg, server)
            conn.execute("create table if not exists t (i int)")
            for _ in range(3):
                conn.execute("insert into t select generate_series(1, 20000)")
            arrived(cfg, server)
    run = run_physical_backup(cfg)
    assert run.ok and verify_run(run)["ok"], run.data
    folder = archive_folder(cfg.backup.storage, run.data["system_identifier"])
    files = sorted(folder.glob("*.gz.age"))
    assert len(files) > 2 and check_archive(folder) == []
    files[1].write_bytes(files[1].read_bytes()[:-1])
    assert "checksum does not match" in check_archive(folder)[0]
    assert sealed.facts(files[0])["length"] == 2**20
