"""Physical backups of MySQL and MariaDB: everything that needs no server."""

from __future__ import annotations

import os
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from pydantic import ValidationError

from backup_guard import binlog, cycle, mysql_physical, mysql_server
from backup_guard.config import Config
from backup_guard.manifest import Run, save_state, sha256_file
from backup_guard.mysql_physical import (
    ArchiveError,
    _bandwidth,
    _check_clone_version,
    _server_program,
    copy_problem,
    layout,
    pack,
    unpack_copy,
)
from backup_guard.mysql_server import find_server, numbers, stop_leftover
from backup_guard.mysqltools import Endpoint
from backup_guard.tools import ToolError

from .conftest import make_run

NOW = datetime(2026, 12, 26, 12, tzinfo=timezone.utc)


def settings(storage="/backups", engine="mysql", physical=None, **more) -> dict:
    return {
        "source": {"engine": engine, "host": "db", **more.pop("source", {})},
        "backup": {"storage": str(storage)},
        "physical": {} if physical is None else physical,
        **more,
    }


# ----------------------------------------------------------------------------- config


@pytest.mark.parametrize("engine", ["mysql", "mariadb"])
def test_config_takes_physical(engine):
    cfg = Config.model_validate(settings(engine=engine, logical=False, binlog={}))
    assert cfg.kinds == ["physical"]
    assert cfg.log_kind == "physical"
    assert cfg.moment_kinds == ["physical"]
    assert cfg.recovery_test_every == "1w"


@pytest.mark.parametrize(
    "data, said",
    [
        (settings(engine="oracle", source={"service": "X"}), "not for Oracle"),
        (settings(physical={"wal": {}}), "see binlog"),
        (settings(physical={"checkpoint": "fast"}), "checkpoint is for PostgreSQL"),
        (settings(engine="mariadb", physical={"max_rate": "10M"}), "not for MariaDB"),
        (settings(engine="mariadb", physical={"empty_tables": ["a.b"]}), "not for MariaDB"),
        (settings(engine="postgresql", physical={"empty_tables": ["a.b"]}), "is for MySQL"),
        (settings(source={"host": "/run/mysqld.sock"}), "not a socket"),
        (settings(source={"sslmode": "verify-full", "ssl_ca": "/ca"}), "verify-ca"),
    ],
)
def test_config_refuses_what_cannot_work(data, said):
    with pytest.raises(ValidationError, match=said):
        Config.model_validate(data)


def test_which_kinds_can_be_tested():
    def kinds(**more) -> list[str]:
        return Config.model_validate(settings(binlog={}, **more)).moment_kinds

    scratch = {"target": "host=scratch"}
    assert kinds(restore_test=scratch) == ["logical", "physical"]
    assert kinds() == ["physical"]
    assert kinds(restore_test={**scratch, "enabled": False}) == ["physical"]
    assert kinds(restore_test=scratch, physical={"restore_test": {"enabled": False}}) == ["logical"]


def test_taking_turns(storage):
    data = settings(storage, restore_test={"target": "host=scratch"}, binlog={})
    cfg = Config.model_validate(data)
    key = cfg.source.key
    source = f"u@{key}/"
    logical = make_run(storage, NOW - timedelta(days=1), source=source)
    physical = make_run(storage, NOW, source=source, kind="physical")

    def following(**last) -> str:
        if last:
            save_state(storage, key, binlog.MOMENT_TEST, last)
        return cycle._moment_kind(cfg, cycle._own_runs(cfg))

    assert following() == "logical", "the physical one does not know its position"
    for run in (physical, logical):
        run.data["binlog"] = {"server": "s", "file": "b.000001", "position": 4, "created": 1}
        run.save()
    assert following() == "physical"
    assert following(ok=True, kind="physical") == "logical"
    assert following(ok=True) == "physical", "0.6 did not write the kind down"
    # What has failed has to pass before the other one gets its turn.
    assert following(ok=False, kind="physical") == "physical"
    assert following(ok=False, kind="logical") == "logical"


# ----------------------------------------------------------------------------- the archive


@pytest.fixture
def folder(tmp_path):
    data = tmp_path / "data"
    (data / "shop").mkdir(parents=True)
    (data / "empty").mkdir()
    (data / "#innodb_temp").mkdir()
    (data / "#innodb_temp" / "x").write_bytes(b"x")
    (data / "ibdata1").write_bytes(os.urandom(3_000_000) + bytes(20_000_000))
    (data / "shop" / "a@0020b.ibd").write_bytes(b"rows" * 1000)
    (data / "auto.cnf").write_text("[auto]\nserver-uuid=1\n")
    return data


def copy_of(folder, tmp_path, level=6) -> Run:
    path = tmp_path / f"run-{level}"
    path.mkdir()
    out = path / ("data.tar.gz" if level else "data.tar")
    files, size = pack(folder, out, level)
    entry = {"name": out.name, "kind": "data", "size": out.stat().st_size}
    run = Run(path, {"engine": "mysql", "type": "physical", "cluster_files": files})
    run.data |= {"cluster_bytes": size, "files": [{**entry, "sha256": sha256_file(out)}]}
    return run


@pytest.mark.parametrize("level", [0, 1, 6])
def test_pack_and_unpack(folder, tmp_path, level):
    run = copy_of(folder, tmp_path, level)
    assert copy_problem(run) is None
    if level:  # an ordinary file, so nobody needs backup-guard to read it
        subprocess.run(["gzip", "-t", run.path / "data.tar.gz"], check=True)
        assert run.files[0]["size"] < 4_000_000
    new = tmp_path / "new"
    assert unpack_copy(run, new) == 2
    found = sorted(str(p.relative_to(new)) for p in new.rglob("*"))
    assert found == ["empty", "ibdata1", "shop", "shop/a@0020b.ibd"]
    assert (new / "ibdata1").read_bytes() == (folder / "ibdata1").read_bytes()
    assert (new / "ibdata1").stat().st_mode & 0o777 == 0o600
    with pytest.raises(ArchiveError, match="not empty"):
        unpack_copy(run, new)


def test_links_are_refused(folder, tmp_path):
    (folder / "shop" / "t.MYD").symlink_to("/etc/passwd")
    with pytest.raises(ArchiveError, match="outside the data directory"):
        copy_of(folder, tmp_path)


def test_damaged_archives(folder, tmp_path):
    run = copy_of(folder, tmp_path)
    path = run.path / "data.tar.gz"
    good = path.read_bytes()
    for bad in (good[:1000], good[: len(good) // 2], good[:-1], good + b"x", b"", b"x" * 1000):
        path.write_bytes(bad)
        assert copy_problem(run), len(bad)
    path.write_bytes(good)
    run.data["cluster_files"] += 1
    assert "instead of 3" in copy_problem(run)
    run.data["files"] = []
    assert "lacks" in copy_problem(run)


def test_a_full_disk_is_no_damage(folder, tmp_path, monkeypatch):
    run = copy_of(folder, tmp_path)

    def full(*_args):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(mysql_physical.shutil, "copyfileobj", full)
    with pytest.raises(ArchiveError, match="cannot write .*No space left"):
        unpack_copy(run, tmp_path / "new")


@pytest.mark.parametrize(
    "bad",
    [
        {"plugin_load": "x.so"},
        {"innodb_page_size": "16384 --init-file=/x"},
        {"innodb_data_file_path": "/etc/passwd:12M"},
        {"innodb_data_file_path": "../x:12M:autoextend"},
        {"lower_case_table_names": "3"},
    ],
)
def test_settings_from_a_manifest_are_not_trusted(bad):
    run = Run(None, {"server_settings": bad})
    with pytest.raises(ToolError, match="not supported"):
        layout(run)


def test_usual_settings():
    good = {
        "innodb_page_size": "65536",
        "innodb_data_file_path": "ibdata1:1G;ibdata2:12M:autoextend:max:10G",
        "lower_case_table_names": "1",
    }
    assert layout(Run(None, {"server_settings": good})) == good


# ----------------------------------------------------------------------------- programs


def fake(folder, name: str, version: str) -> None:
    folder.mkdir(exist_ok=True)
    path = folder / name
    path.write_text(f"#!/bin/sh\necho '{name}  Ver {version} for Linux on x86_64 (x)'\n")
    path.chmod(0o755)


def test_find_server(tmp_path, monkeypatch):
    monkeypatch.setattr(mysql_server, "_FOLDERS", ())
    old, new, maria = tmp_path / "old", tmp_path / "new", tmp_path / "maria"
    fake(old, "mysqld", "8.4.3")
    fake(new, "mysqld", "8.4.13")
    fake(maria, "mysqld", "11.8.2-MariaDB")
    monkeypatch.setenv("PATH", os.pathsep.join(map(str, (maria, old, new, "/bin", "/usr/bin"))))
    assert find_server(False, "8.4.3").path.parent == old
    assert find_server(False, "8.4.7-7").path.parent == new
    assert find_server(True, "11.8.5-MariaDB-log").path.parent == maria
    assert find_server(False, "8.4.7", new).version == (8, 4, 13)
    with pytest.raises(ToolError, match=r"MySQL 8\.4, 8\.4\.14 or newer.*is 8\.4\.13"):
        find_server(False, "8.4.14")
    with pytest.raises(ToolError, match=r"MySQL 9\.7"):
        find_server(False, "9.7.1")
    with pytest.raises(ToolError, match=r"MariaDB 11\.4 where"):
        find_server(True, "11.4.1-MariaDB")


def test_find_server_skips_a_folder_it_may_not_read(tmp_path, monkeypatch):
    monkeypatch.setattr(mysql_server, "_FOLDERS", ())
    closed, good = tmp_path / "closed", tmp_path / "good"
    fake(closed, "mysqld", "8.4.13")
    fake(good, "mysqld", "8.4.5")
    is_file = Path.is_file

    def refuse(path, *args, **kwargs):
        if path.parent == closed:
            raise PermissionError(13, "Permission denied", str(path))
        return is_file(path, *args, **kwargs)

    monkeypatch.setattr(Path, "is_file", refuse)
    monkeypatch.setenv("PATH", os.pathsep.join(map(str, (closed, good, "/bin", "/usr/bin"))))
    assert find_server(False, "8.4.3").path.parent == good


def test_numbers():
    assert numbers("8.0.36-28") == (8, 0, 36)
    assert numbers("26.10.0") == (26, 10, 0)
    with pytest.raises(ToolError):
        numbers("x")


def test_versions_that_can_clone(tmp_path):
    def ours(*version):
        return mysql_server.Program(tmp_path, False, version)

    _check_clone_version(ours(8, 4, 13), "8.4.2")
    _check_clone_version(ours(8, 0, 46), "8.0.37")
    _check_clone_version(ours(8, 0, 30), "8.0.30")
    with pytest.raises(ToolError, match="the very same version"):
        _check_clone_version(ours(8, 0, 46), "8.0.36")
    source = {"engine": "mysql", "databases": "all"}
    cfg = Config.model_validate({"source": source, "backup": {"storage": "/x"}, "physical": {}})
    for version in ("8.0.16", "5.7.44-log", "5.5.62"):
        with pytest.raises(ToolError, match=r"8\.0\.17 or newer.* use dumps"):
            _server_program(cfg, version)


def test_bandwidth():
    assert [_bandwidth(r) for r in (None, "50M", "50000", "100", "2048k")] == [0, 50, 48, 1, 2]


def test_only_the_reason_of_a_failure_is_told(tmp_path, monkeypatch):
    tool = tmp_path / "mariadb-backup"
    tool.write_text(
        "#!/bin/sh\n"
        'for i in $(seq 9000); do echo "[00] 2026-12-26 10:11:12 >> copying ./shop/$i.ibd" >&2;'
        " done\n"
        "echo '[00] 2026-12-26 10:11:12 Warning: something' >&2\n"
        "echo '[00] FATAL ERROR: 2026-12-26 10:11:12 the disk is full' >&2\nexit 1\n"
    )
    tool.chmod(0o755)
    with pytest.raises(ToolError) as caught:
        mysql_physical._run_backup_program(Endpoint(mariadb=True), [str(tool)], 60)
    text = str(caught.value)
    assert "the disk is full" in text and "Warning" not in text
    assert len(text) < 300


def test_only_our_own_server_is_stopped(tmp_path):
    """The number in a leftover file may belong to someone else by now."""
    other = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        (tmp_path / "server.pid").write_text(str(other.pid))
        stop_leftover(tmp_path)
        assert other.poll() is None
    finally:
        other.kill()
        other.wait()
    mine = f"--pid-file={tmp_path / 'server.pid'}"
    ours = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)", mine])
    (tmp_path / "server.pid").write_text(str(ours.pid))
    try:
        # It becomes a child without a parent in real life. Here, somebody has to collect it.
        waiter = threading.Thread(target=ours.wait)
        waiter.start()
        stop_leftover(tmp_path)
        waiter.join(5)
        assert ours.poll() == -9
    finally:
        ours.kill()


def test_root_is_told_before_anything_is_copied(monkeypatch):
    monkeypatch.setattr(mysql_server.os, "geteuid", lambda: 0)
    with pytest.raises(ToolError, match="ordinary user"):
        mysql_server.not_as_root()
