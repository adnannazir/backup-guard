"""Physical backups end to end: copied, damaged, started again and read."""

from __future__ import annotations

import io
import os
import shutil
import subprocess
import tarfile
import threading
import time

import pytest

from backup_guard.cycle import do_backup, do_restore_test
from backup_guard.manifest import list_runs, sha256_file
from backup_guard.physical import (
    ArchiveError,
    check_cluster,
    point_tablespaces,
    read_backup_manifest,
    run_physical_backup,
    walk_archive,
)
from backup_guard.physical_test import SERVER_TOOLS, find_bin_dir, run_physical_test
from backup_guard.restore_test import RestoreTestError
from backup_guard.verify import verify_run

from .clusters import Cluster, find_bin
from .test_integration import checks_of, invoke, make_config, write_config

integration = pytest.mark.integration


@pytest.fixture(scope="module")
def tablespaced(tmp_path_factory):
    """A server with a tablespace, a prepared transaction and settings a copy must not use."""
    if os.geteuid() == 0:
        pytest.skip("PostgreSQL does not run as root")
    root = tmp_path_factory.mktemp("physical")
    marker = root / "archived"
    server = Cluster(
        root,
        "busy",
        "archive_mode=on",
        f"archive_command='touch {marker}'",
        initdb=("--data-checksums",),
    )
    (root / "fast disk").mkdir()
    with server.connect() as conn:
        conn.execute(f"create tablespace fast location '{root / 'fast disk'}'")
        conn.execute("create database app")
        conn.execute("alter system set archive_command = 'false'")
    with server.connect("app") as conn:
        conn.execute(
            "create table hot tablespace fast as select g id from generate_series(1,999) g"
        )
        conn.execute("create table cold as select g id from generate_series(1,555) g")
        conn.execute("begin; insert into cold values (0); prepare transaction 'open'")
    server.marker = marker
    yield server
    server.stop()


def physical_config(tmp_path, server, scratch=None, checks=(), **options):
    cfg = make_config(
        tmp_path,
        server,
        scratch or server,
        physical={
            "checkpoint": "fast",
            "compress": 1,
            "restore_test": {"checks": list(checks)},
            **options,
        },
    )
    return cfg


@integration
def test_backup_verify_and_start_the_copy(tmp_path, source, tablespaced):
    checks = [
        {"name": "hot rows", "database": "app", "sql": "select count(*) = 999 from hot"},
        {"name": "cold rows", "database": "app", "sql": "select count(*) = 555 from cold"},
    ]
    cfg = physical_config(tmp_path, tablespaced, checks=checks)
    run = run_physical_backup(cfg)
    assert run.ok, run.data["errors"]
    assert {f["kind"] for f in run.files} == {"base", "tablespace", "wal", "backup_manifest"}
    assert verify_run(run)["ok"], run.data["verify"]

    space = tablespaced.root.parent / "fast disk"
    before = {p: p.stat().st_mtime_ns for p in space.rglob("*")}
    result = run_physical_test(cfg, run)
    assert result["ok"], result
    cluster = checks_of(result, "whole cluster")
    assert cluster["page checksums"]["detail"] == "every page is good"
    assert cluster["pg_verifybackup"]["ok"]
    assert checks_of(result, "app")["hot rows"]["ok"]
    # nothing is left, and the original server's tablespace was not touched
    left = {p.name for p in (tmp_path / "backups").iterdir()}
    assert left == {run.run_id}
    assert {p: p.stat().st_mtime_ns for p in space.rglob("*")} == before
    with tablespaced.connect("app") as conn:
        assert conn.execute("select count(*) from hot").fetchone()[0] == 999


@integration
@pytest.mark.parametrize("compress", [0, 6])
def test_restore_cluster_command(tmp_path, source, tablespaced, compress):
    cfg = physical_config(tmp_path, tablespaced, compress=compress, max_rate="100M")
    path = write_config(tmp_path, cfg)
    invoke(path, "backup", "--type", "physical")
    run = list_runs(tmp_path / "backups")[0]
    oid = next(f["name"].split(".")[0] for f in run.files if f["kind"] == "tablespace")
    new, space = tmp_path / "new data", tmp_path / "new \\ space"

    output = invoke(path, "restore-cluster", "-D", str(new), code=1)
    assert f"tablespaces {oid}" in output and not new.exists()
    invoke(path, "restore-cluster", "-D", str(new), "--tablespace", f"{oid}={space}")
    assert (new / "pg_tblspc" / oid).resolve() == space
    again = invoke(
        path, "restore-cluster", "-D", str(new), "--tablespace", f"{oid}={space}", code=1
    )
    assert "is not empty" in again

    from .clusters import PASSWORD, free_port

    port = free_port()
    with (new / "postgresql.conf").open("a") as conf:
        conf.write(f"\nport={port}\narchive_mode=off\n")
    server = object.__new__(Cluster)
    server.bin, server.data, server.log, server.port = find_bin(), new, tmp_path / "log", port
    server.start()
    try:
        assert PASSWORD in server.dsn
        with server.connect("app") as conn:
            assert conn.execute("select count(*) from hot").fetchone()[0] == 999
            found = conn.execute(
                "select pg_tablespace_location(oid) from pg_tablespace where spcname = 'fast'"
            ).fetchone()[0]
            assert found == str(space)
    finally:
        server.stop()


@integration
@pytest.mark.usefixtures("plain_files")
def test_damage_is_found(tmp_path, source, tablespaced):
    cfg = physical_config(tmp_path, tablespaced, compress=0)
    run = run_physical_backup(cfg)
    base = run.path / "base.tar"
    entry = next(f for f in run.files if f["name"] == "base.tar")

    # Damage a table, then fix up our own checksum, so only PostgreSQL's manifest can tell.
    with tarfile.open(base) as tar:
        victim = max(
            (m for m in tar if m.isreg() and "/base/" in f"/{m.name}"), key=lambda m: m.size
        )
    with base.open("r+b") as fh:
        fh.seek(victim.offset_data + 100)
        fh.write(b"\xff\xff\xff")
    assert "checksum does not match" in verify_run(run)["problems"][0]
    entry["sha256"] = sha256_file(base)
    assert "does not match backup_manifest" in verify_run(run)["problems"][0]
    result = run_physical_test(cfg, run)
    assert not result["ok"]
    assert (
        "does not match backup_manifest" in checks_of(result, "whole cluster")["restore"]["detail"]
    )


@integration
@pytest.mark.usefixtures("plain_files")
def test_missing_wal_is_found(tmp_path, source, tablespaced):
    run = run_physical_backup(physical_config(tmp_path, tablespaced, compress=0))
    wal = run.path / "pg_wal.tar"
    with tarfile.open(wal, "w"):
        pass
    entry = next(f for f in run.files if f["kind"] == "wal")
    entry.update(size=wal.stat().st_size, sha256=sha256_file(wal))
    with pytest.raises(ArchiveError, match="no WAL"):
        check_cluster(run)


@integration
def test_failing_check_and_missing_database(tmp_path, source, tablespaced):
    checks = [{"name": "impossible", "database": "app", "sql": "select false"}]
    cfg = physical_config(tmp_path, tablespaced, checks=checks)
    run = run_physical_backup(cfg)
    run.data["databases"].append("vanished")
    result = run_physical_test(cfg, run)
    assert not result["ok"]
    assert not checks_of(result, "app")["impossible"]["ok"]
    assert not checks_of(result, "vanished")["database"]["ok"]


@integration
def test_the_copy_cannot_archive(tmp_path, source, tablespaced):
    """The marker is written by the original server's archive_command only."""
    with tablespaced.connect() as conn:
        conn.execute("select pg_switch_wal()")
    deadline = time.monotonic() + 5
    while not tablespaced.marker.exists() and time.monotonic() < deadline:
        time.sleep(0.1)
    cfg = physical_config(tmp_path, tablespaced)
    run = run_physical_backup(cfg)
    tablespaced.marker.unlink(missing_ok=True)
    assert run_physical_test(cfg, run)["ok"]
    assert not tablespaced.marker.exists()


@integration
def test_replication_right_is_needed(tmp_path, source, tablespaced):
    from .clusters import PASSWORD

    with tablespaced.connect() as conn:
        conn.execute(f"create role norep login password '{PASSWORD}'")
    try:
        cfg = physical_config(tmp_path, tablespaced)
        cfg.source.user = "norep"
        event = do_backup(cfg, "physical")
        assert not event.ok
        assert "replication" in " ".join(event.details).lower() or "pg_hba" in " ".join(
            event.details
        )
        assert "ALTER ROLE norep REPLICATION" in invoke(
            write_config(tmp_path, cfg), "doctor", code=1
        )
    finally:
        with tablespaced.connect() as conn:
            conn.execute("drop role norep")


@integration
def test_full_cycle_takes_both_kinds_when_due(tmp_path, source, scratch, shop):
    cfg = physical_config(tmp_path, source, scratch, every="1w")
    path = write_config(tmp_path, cfg)
    first = invoke(path, "run")
    assert "physical backup of the whole cluster" in first
    assert first.count("restored and checked") == 2
    second = invoke(path, "run")
    assert "physical" not in second
    assert [r.type for r in list_runs(tmp_path / "backups")].count("physical") == 1


@integration
def test_physical_only(tmp_path, source, scratch, shop):
    cfg = physical_config(tmp_path, source)
    cfg.logical, cfg.restore_test = False, None
    path = write_config(tmp_path, cfg)
    output = invoke(path, "run")
    assert "✓ physical backup" in output and "restored and checked" in output
    assert "Last good backup" in invoke(path, "status")


@integration
def test_no_server_programs_is_an_error_not_a_pass(tmp_path, source, tablespaced):
    cfg = physical_config(tmp_path, tablespaced)
    cfg.physical.restore_test.bin_dir = tmp_path
    do_backup(cfg, "physical")
    event = do_restore_test(cfg, kind="physical")
    assert not event.ok and "not found in" in event.details[0]


# --- without a server ---------------------------------------------------------------------------


def make_tar(path, *members):
    with tarfile.open(path, "w") as tar:
        for name, kind, content in members:
            info = tarfile.TarInfo(name)
            info.type = kind
            info.size = len(content)
            info.linkname = "/etc"
            tar.addfile(info, io.BytesIO(content))


@pytest.mark.parametrize(
    "member",
    [
        ("../escape", tarfile.REGTYPE, b"x"),
        ("/etc/cron.d/x", tarfile.REGTYPE, b"x"),
        ("base/../../x", tarfile.REGTYPE, b"x"),
        ("base/link", tarfile.SYMTYPE, b""),
        ("base/hard", tarfile.LNKTYPE, b""),
        ("dev", tarfile.CHRTYPE, b""),
    ],
)
def test_hostile_archives_are_refused(tmp_path, member):
    make_tar(tmp_path / "a.tar", member)
    with pytest.raises(ArchiveError):
        walk_archive(tmp_path / "a.tar", "", lambda *_: None)


def test_truncated_archive_is_refused(tmp_path):
    path = tmp_path / "a.tar"
    make_tar(path, ("f", tarfile.REGTYPE, b"x" * 5000))
    os.truncate(path, 2000)
    with pytest.raises(ArchiveError):
        walk_archive(path, "", lambda _n, stream, _s: stream.read())


def test_changed_backup_manifest_is_refused(tmp_path):
    path = tmp_path / "backup_manifest"
    path.write_text('{ "Files": [],\n"Manifest-Checksum": "00"}\n')
    with pytest.raises(ArchiveError, match="own checksum"):
        read_backup_manifest(path)
    path.write_text("{")
    with pytest.raises(ArchiveError, match="cannot be read"):
        read_backup_manifest(path)


def test_tablespace_map_never_keeps_original_folders(tmp_path):
    path = tmp_path / "tablespace_map"
    path.write_text("16385 /production/tablespace\n")
    point_tablespaces(tmp_path, {"16385": tmp_path / "new"})
    assert path.read_text() == f"16385 {tmp_path / 'new'}\n"
    path.write_text("16385 /production/tablespace\n")
    point_tablespaces(tmp_path, {})
    assert not path.exists()


def test_wrong_server_version_is_not_used(tmp_path):
    for tool in SERVER_TOOLS:
        (tmp_path / tool).write_text("#!/bin/sh\necho 'postgres (PostgreSQL) 11.2'\n")
        (tmp_path / tool).chmod(0o755)
    assert subprocess.run([tmp_path / "postgres"], capture_output=True, check=True).stdout
    assert shutil.which(str(tmp_path / "postgres"))
    with pytest.raises(RestoreTestError, match="not found"):
        find_bin_dir(17, tmp_path)
    assert find_bin_dir(11, tmp_path) == tmp_path


@integration
def test_a_tablespace_made_during_the_backup(tmp_path, source, monkeypatch):
    """Replay would link the copy to the folder that the running server uses."""
    from backup_guard import physical

    place = tmp_path / "live space"
    place.mkdir()
    real = physical.run_tool
    monkeypatch.setattr(physical, "run_tool", lambda args, *a, **k: slow(args, *a, **k))

    def slow(args, *a, **k):
        thread = threading.Thread(target=create)
        thread.start()
        try:
            return real([*args, "--max-rate=8M"], *a, **k)
        finally:
            thread.join()

    def create():
        with source.connect() as conn:
            # Not before the copy has read the list of tablespaces and has begun to send.
            streaming = (
                "select count(*) from pg_stat_progress_basebackup where phase like 'stream%'"
            )
            while conn.execute(streaming).fetchone()[0] == 0:
                time.sleep(0.02)
            conn.execute(f"create tablespace meanwhile location '{place}'")

    cfg = physical_config(tmp_path, source)
    try:
        run = run_physical_backup(cfg)
        assert run.ok, run.data["errors"]
        result = run_physical_test(cfg, run)
        assert not result["ok"]
        assert "was created while the backup was made" in str(result["databases"][0])
        path = write_config(tmp_path, cfg)
        output = invoke(path, "restore-cluster", "-D", str(tmp_path / "new"), code=1)
        assert "live space" in output and "not empty" in output
    finally:
        with source.connect() as conn:
            conn.execute("drop tablespace if exists meanwhile")
