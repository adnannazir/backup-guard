"""Physical backups of MySQL and MariaDB, against a real server.

They need the server programs of the same series on the PATH, an ordinary user, and for MariaDB
the data directory of the source, mounted under the same path. Like the tests of the binary log,
they need the servers for themselves: tests/run-mysql.sh takes care of all that.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path

import pytest
from click.testing import CliRunner

from backup_guard import binlog, mysql_physical, mysql_recovery
from backup_guard.backup import BackupError, run_backup
from backup_guard.binlog_replay import Goal
from backup_guard.binlog_stream import server_position
from backup_guard.cli import main
from backup_guard.config import Config, load_config
from backup_guard.crypto import generate_key, keyring
from backup_guard.cycle import do_recovery_test, do_restore_test, locked
from backup_guard.doctor import examine
from backup_guard.manifest import is_good, list_runs, sha256_file
from backup_guard.mysql_physical import layout, unpack_copy
from backup_guard.mysql_physical_test import restore_folder
from backup_guard.mysql_recovery_test import run_recovery_test
from backup_guard.mysql_server import ACCOUNT, LocalServer, find_server
from backup_guard.mysqltools import query, quote
from backup_guard.physical import run_physical_backup
from backup_guard.physical_test import run_physical_test
from backup_guard.report import render_html
from backup_guard.retention import delete_run
from backup_guard.status import check_health
from backup_guard.tools import ToolError
from backup_guard.verify import verify_run

from . import mysql_servers
from .conftest import files_with
from .test_binlog_servers import (  # noqa: F401
    LATER,
    ODD,
    Busy,
    Receiving,
    _pair,
    cfg,
    difference,
    file_config,
    guard,
    moment,
    play,
    receiving,
    scratch,
    shops,
    source,
    state_of,
)
from .test_remote import config as bucket_config
from .test_remote import keys, needs_s3, remote  # noqa: F401

pytestmark = pytest.mark.mysql
# ruff: noqa: F811


@pytest.fixture(scope="module", autouse=True)
def _can_copy(_pair):
    server = _pair[0]
    if os.geteuid() == 0:
        pytest.skip("a database server does not run as root")
    try:
        find_server(server.mariadb, server.version)
    except ToolError as exc:
        pytest.skip(str(exc))
    if not server.mariadb and "clone" not in {row[0] for row in server.run("show plugins")}:
        server.run("install plugin clone soname 'mysql_clone.so'")


@pytest.fixture
def both(cfg):
    return with_copies(cfg)


def with_copies(cfg, **physical) -> Config:
    data = cfg.model_dump(mode="json", exclude_defaults=True)
    data["binlog"] = {}
    data["physical"] = physical
    return Config.model_validate(data)


class Opened(mysql_servers.Server):
    def __init__(self, server: LocalServer) -> None:
        self.endpoint = server.endpoint
        self.mariadb = server.program.mariadb
        self.number = server.program.version[:2]


@contextmanager
def opened(run, data: Path, root: Path):
    """What a user would find on a server that is started on a restored folder."""
    root.mkdir()
    program = find_server(run.data["engine"] == "mariadb", run.data["server_version"])
    with LocalServer(program, data, root, layout(run), 120) as server:
        yield Opened(server)


def good_copy(cfg):
    run = run_physical_backup(cfg)
    assert run.ok, run.data["errors"]
    assert verify_run(run)["ok"]
    left = [p.name for p in cfg.backup.storage.iterdir() if p.name.startswith(".physical")]
    assert left == []
    return run


def recovered(cfg, run, goal, folder: Path) -> dict:
    mark = binlog.run_mark(run)
    archive = binlog.archive_folder(cfg.backup.storage, mark.server)
    plan = mysql_recovery.make_plan(run, archive, goal, covered_until=binlog.covered_until(cfg))
    print("\n".join([*plan.lines, *restore_folder(run, folder, plan=plan)]))
    assert not folder.with_name(f"{folder.name}.recovery").exists()
    with opened(run, folder, folder.with_name(f"{folder.name}-look")) as server:
        accounts = {row[0] for row in server.run("select user from mysql.user")}
        assert accounts - {ACCOUNT}
        return state_of(server)


def test_a_copy_has_everything(both, source, shops, tmp_path):
    source.run("drop user if exists app", "create user app identified by 'x-P4ssw0rd-x'")
    source.run(f"grant select on {quote('one')}.* to app")
    try:
        source.run("alter table one.log engine = InnoDB")
        expected = state_of(source)
        run = good_copy(both)
        assert set(shops) <= set(run.data["databases"])
        result = run_physical_test(both, run)
        assert result["ok"], result
        assert result["databases"][0]["database"] == "whole server"
        folder = tmp_path / "new"
        restore_folder(run, folder)
        assert folder.stat().st_mode & 0o777 == 0o700
        assert all(p.stat().st_mode & 0o077 == 0 for p in folder.rglob("*"))
        with opened(run, folder, tmp_path / "look") as server:
            assert difference(state_of(server), expected) == []
            grants = [row[0] for row in server.run("show grants for app")]
            assert any("SELECT ON `one`.*" in grant for grant in grants)
            assert server.run("select @@event_scheduler")[0][0] in ("OFF", "DISABLED")
        assert (tmp_path / "look" / "server.err").exists()
    finally:
        source.run("drop user app")


def test_writing_goes_on(both, source, shops, receiving):
    """Copies that are made while rows change have to fit their position exactly."""
    with Busy(source, shops) as busy:
        for _ in range(2):
            before = busy.done
            run = good_copy(both)
            assert busy.done > before
            for _ in range(2):
                result = run_recovery_test(both, run)
                assert result["ok"], result
                assert result["kind"] == "physical"
    assert {d["database"] for d in result["databases"]} >= {"whole server", *shops}


def test_recovery_to_several_moments(both, source, shops, receiving, tmp_path):
    moments = [moment(source)]
    run = good_copy(both)
    moments = []
    for text in LATER:
        for name in shops:
            play(source, name, text)
        moments.append(moment(source))
    source.run("drop database one", "create database one", "create table one.t as select 1 as a")
    source.run("create database later", "create table later.t as select 1 as a")
    moments.append(moment(source))
    with source.connect() as conn:
        receiving.wait_for(server_position(conn))
    time.sleep(6)  # until the time is covered, too
    for number, (to_time, to_position, expected) in enumerate(moments):
        for goal in (to_time, to_position):
            folder = tmp_path / f"new-{number}-{'time' if goal.time else 'position'}"
            for database in shops:  # a table in memory is empty whenever a server starts
                if (database, "mem", "rows") in expected:
                    expected[database, "mem", "rows"] = []
            assert difference(recovered(both, run, goal, folder), expected) == []
            shutil.rmtree(folder)


def test_a_recovery_that_fails(both, source, shops, receiving, tmp_path, monkeypatch):
    run = good_copy(both)
    source.run(
        "create table one.new_one (id int primary key)", "insert into one.new_one values (1)"
    )
    with source.connect() as conn:
        receiving.wait_for(server_position(conn))
    mark = binlog.run_mark(run)
    archive = binlog.archive_folder(both.backup.storage, mark.server)
    plan = mysql_recovery.make_plan(run, archive, Goal())
    folder = tmp_path / "new"
    real = LocalServer._wait

    def wait(server, deadline):
        real(server, deadline)
        with server.endpoint.connect() as conn:  # as if the copy did not fit the log
            query(conn, "create table one.new_one (id int)")

    monkeypatch.setattr(LocalServer, "_wait", wait)
    with pytest.raises(ToolError, match=r"already exists.*so do not use it"):
        restore_folder(run, folder, plan=plan)
    assert not folder.with_name("new.recovery").exists()
    assert not _processes(str(folder))


def test_both_kinds_take_turns(both, source, shops, receiving):
    logical, physical = run_backup(both), good_copy(both)
    assert logical.ok and verify_run(logical)["ok"]
    seen = []
    for _ in range(3):
        event = do_recovery_test(both)
        assert event.ok, event
        seen.append(event.run_id)
    assert set(seen) == {logical.run_id, physical.run_id} and seen[0] == seen[2] != seen[1]
    health = check_health(both)
    assert health.wal.since and not health.wal.missing
    # Neither may be deleted from the log's point of view.
    delete_run(logical)
    folder = binlog.archives(both.backup.storage)[0]
    source.run("flush binary logs", "flush binary logs")
    marks, reason = binlog.needed_from(folder, list_runs(both.backup.storage))
    assert reason is None
    assert min(marks)[1] == binlog.run_mark(physical).position.number


def test_tables_that_would_come_back_empty(cfg, source, shops, tmp_path):
    source.run("create table one.old_one (id int) engine = myisam")
    source.run("insert into one.old_one values (1), (2)")
    if source.mariadb:  # it copies them as they are
        run = good_copy(with_copies(cfg))
    else:
        with pytest.raises(BackupError, match=r"one\.old_one \(MyISAM\).*empty_tables"):
            run_physical_backup(with_copies(cfg))
        run = good_copy(with_copies(cfg, empty_tables=["one.old*"]))
    folder = tmp_path / "new"
    restore_folder(run, folder)
    with opened(run, folder, tmp_path / "look") as server:
        rows = server.run("select count(*) from one.old_one")[0][0]
        assert rows == (2 if source.mariadb else 0)


def test_a_table_with_a_folder_of_its_own(cfg, source, shops):
    if not source.mariadb:
        pytest.skip("MySQL has to be started with --innodb-directories for that")
    for engine in ("InnoDB", "MyISAM"):
        source.run(f"create table one.away (id int) engine = {engine} data directory = '/tmp'")
        with pytest.raises(BackupError, match="not supported"):
            run_physical_backup(with_copies(cfg))
        source.run("drop table one.away")


# ----------------------------------------------------------------------------- faults


def repacked(run, folder: Path) -> None:
    """Make an archive of a changed folder, with a manifest that fits, so only a look can tell."""
    path = run.path / "data.tar.gz"
    path.unlink()
    files, size = mysql_physical.pack(folder, path, 1)
    run.data |= {"cluster_files": files, "cluster_bytes": size}
    run.data["files"][0] |= {"size": path.stat().st_size, "sha256": sha256_file(path)}
    run.save()


def spoil(body: bytes) -> bytes:
    """Overwrite the middle of a page that has rows in it."""
    pages = [
        at
        for at in range(0, len(body), 16384)
        if body[at + 24 : at + 26] == b"\x45\xbf"  # belongs to an index
        and body[at + 64 : at + 66] == b"\0\0"  # which ends here
        and int.from_bytes(body[at + 54 : at + 56], "big") > 10  # rows
    ]
    at = pages[len(pages) // 2] + 5000
    return body[:at] + b"damaged!" * 40 + body[at + 320 :]


@pytest.mark.usefixtures("plain_files")
def test_damage_is_found(cfg, source, shops, tmp_path):
    cfg = with_copies(cfg)
    source.run("create table one.big (id int primary key auto_increment, t varchar(200))")
    source.run("insert into one.big (t) values (repeat('x', 200))")
    for _ in range(11):
        source.run("insert into one.big (t) select t from one.big")
    run = good_copy(cfg)
    folder = tmp_path / "new"
    restore_folder(run, folder)
    with opened(run, folder, tmp_path / "look"):
        pass  # until it has been stopped once, its redo log might repair what is damaged now
    table = folder / "one" / "big.ibd"
    table.write_bytes(spoil(table.read_bytes()))
    repacked(run, folder)
    assert verify_run(run)["ok"]  # it is what the manifest says
    result = run_physical_test(cfg, run)
    assert not result["ok"]
    assert "big: " in json.dumps(result), result
    # And the archive itself.
    path = run.path / "data.tar.gz"
    good = path.read_bytes()
    for bad in (good[: len(good) // 2], good[:5000] + b"x" + good[5001:]):
        path.write_bytes(bad)
        assert not verify_run(run)["ok"]
        with pytest.raises(mysql_physical.ArchiveError):
            unpack_copy(run, cfg.backup.storage / f"new-{len(bad)}")
        assert not run_physical_test(cfg, run)["ok"]


def test_a_backup_that_takes_too_long(cfg, source, shops, monkeypatch):
    cfg = with_copies(cfg, timeout="1s")
    if source.mariadb:
        monkeypatch.setattr(mysql_physical, "find_backup_program", lambda folder: "/bin/slow")
        monkeypatch.setattr(mysql_physical, "_backup_version", lambda path: (*source.number, 0))
        real = mysql_physical.program
        monkeypatch.setattr(
            mysql_physical, "program", lambda server, args, limit: _slowly(real, server, limit)
        )
    else:
        monkeypatch.setattr(
            mysql_physical, "_clone_statement", lambda conn, source, target: "select sleep(60)"
        )
    began = time.monotonic()
    run = run_physical_backup(cfg)
    assert time.monotonic() - began < 40
    assert not run.ok
    assert "stopped after 1 seconds" in run.data["errors"][0]
    assert not list(cfg.backup.storage.glob(".physical*"))


def _slowly(real, server, limit):
    script = Path("/tmp") / f"slow-{os.getpid()}"
    script.write_text("#!/bin/sh\nexec sleep 60\n")
    script.chmod(0o700)
    return real(server, [str(script)], limit)


def _processes(text: str) -> list[int]:
    found = []
    for path in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            if text.encode() in path.read_bytes():
                found.append(int(path.parent.name))
        except OSError:
            continue
    return found


def test_a_killed_test_leaves_nothing_running(both, source, shops, tmp_path):
    run = good_copy(both)
    path = file_config(both, tmp_path)
    child = subprocess.Popen(
        [sys.executable, "-m", "backup_guard.cli", "-c", str(path), "restore-test", run.run_id],
        env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)},
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    mine = f"--pid-file={both.backup.storage}/.physical-test-"
    deadline = time.monotonic() + 60
    while not (running := _processes(mine)) or not list(
        both.backup.storage.glob(".physical-test-*/server.pid")
    ):
        assert child.poll() is None, "it was too fast"
        assert time.monotonic() < deadline
        time.sleep(0.02)
    child.send_signal(signal.SIGKILL)
    child.wait()
    assert running
    with locked(both):
        assert not list(both.backup.storage.glob(".physical*"))
    time.sleep(0.5)
    assert not [pid for pid in _processes(mine) if _state(pid) != "Z"]


def _state(pid: int) -> str:
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
    except OSError:
        return "Z"


# ----------------------------------------------------------------------------- rights, passwords


def test_a_backup_user_with_few_rights(cfg, source, shops, receiving, monkeypatch, caplog):
    user, password = "few_rights", "x-P4ss \"w0rd'\\-x"
    monkeypatch.setenv("FEW_RIGHTS", password)
    data = with_copies(cfg).model_dump(mode="json", exclude_defaults=True)
    data["source"] |= {"user": user, "password_env": "FEW_RIGHTS"}
    data["logical"] = False
    data["restore_test"] = None
    data["binlog"] = {}
    few = Config.model_validate(data)
    source.run(f"drop user if exists {user}")
    with source.connect() as conn:
        query(conn, f"create user {user} identified by {conn.escape(password)}")
    try:
        with pytest.raises(BackupError, match="needs for physical: "):
            run_physical_backup(few)
        monitor = "binlog monitor" if source.mariadb else "replication client, backup_admin"
        source.run(f"grant process, reload, replication slave on *.* to {user}")
        source.run(*(f"grant {right} on *.* to {user}" for right in monitor.split(", ")))
        found = [text for ok, text in examine(few) if not ok]
        assert [t for t in found if "physical" in t or "binlog" in t] == [], found
        with caplog.at_level("DEBUG"):
            run = good_copy(few)
            assert run_physical_test(few, run)["ok"]
        assert password not in caplog.text
        assert "P4ss" not in caplog.text and "P4ss" not in (run.path / "manifest.json").read_text()
        # What the user may not see is noticed all the same.
        if not source.mariadb:
            source.run("create table one.hidden (id int) engine = myisam")
            run = run_physical_backup(few)
            assert not run.ok and "one.hidden (MyISAM)" in run.data["errors"][0]
    finally:
        source.run(f"drop user {user}")


@pytest.mark.parametrize("mode", ["require", "verify-ca", "disable"])
def test_encrypted_connection(cfg, source, shops, mode, tmp_path, monkeypatch):
    data = with_copies(cfg).model_dump(mode="json", exclude_defaults=True)
    data["source"]["sslmode"] = mode
    if mode == "require" and ("have_ssl", "DISABLED") in source.run(
        "show variables like 'have_ssl'"
    ):
        pytest.skip("MariaDB before 11.4 has no certificate by itself")
    if mode == "verify-ca":
        if source.mariadb:
            pytest.skip("its certificate has no authority")
        ca = tmp_path / "ca.pem"
        try:
            ca.write_bytes(Path("/var/lib/mysql/ca.pem").read_bytes())
        except OSError:
            pytest.skip("the certificate of the server is not here")
        data["source"]["ssl_ca"] = str(ca)
        fine = Config.model_validate(data)
        good_copy(fine)
        other = tmp_path / "other.pem"
        done = subprocess.run(
            "openssl req -x509 -newkey rsa:2048 -nodes -subj /CN=other -days 2"
            f" -keyout {tmp_path}/key -out {other}",
            shell=True,
            capture_output=True,
        )
        if done.returncode == 0:
            # Only the clone gets the wrong one, to see that it looks at it, too.
            real = mysql_physical.source_endpoint
            monkeypatch.setattr(
                mysql_physical, "source_endpoint", lambda s: _WrongAuthority(real(s), other)
            )
            run = run_physical_backup(fine)
            assert not run.ok, "the clone did not check the authority"
            assert "clone failed" in run.data["errors"][0]
        return
    good_copy(Config.model_validate(data))


class _WrongAuthority:
    def __init__(self, endpoint, ca) -> None:
        self._real, self.ssl_ca = endpoint, ca

    def __getattr__(self, name):
        return getattr(self._real, name)


# ----------------------------------------------------------------------------- the whole tool


@needs_s3
@pytest.mark.usefixtures("plain_files")
def test_everything_from_the_command_line(both, source, shops, tmp_path, remote, keys):
    bucket_config(tmp_path / "unused", remote)  # makes the bucket
    remote["encryption"] = {"recipients": [keys[0]], "identity_file": str(keys[1])}
    path = file_config(both, tmp_path, remote=remote, logical=False, restore_test=None)
    out = guard(path, "doctor", code=1)  # no alert channel is set
    assert "the server can be copied" in out and "server program" in out
    source.run("flush binary logs")
    with Receiving(load_config(path)) as receiving, source.connect() as conn:
        receiving.wait_for(server_position(conn))
        out = guard(path, "run")
        assert "physical backup of the whole server" in out and "recovered to" in out, out
        print(guard(path, "restore-test", "--remote"))
        source.run("insert into one.no_key values (41, 'late')")
        print(guard(path, "restore-test", "--binlog", "--type", "physical"))
        source.run("drop table one.no_key")
        end = server_position(conn)
        receiving.wait_for(end)
        deadline = time.monotonic() + 60
        folder = binlog.archives(both.backup.storage)[0]
        while True:
            state = binlog.receiver_state(both.backup.storage, both.source.key)
            pieces = [p for s in binlog.all_series(folder) for p in s.pieces]
            if pieces[-1].packed and pieces[-1].end >= end.offset and state.get("offsite_at"):
                break
            assert time.monotonic() < deadline, state
            time.sleep(0.5)
        time.sleep(3)
        expected = state_of(source)
        status = guard(path, "status")
        assert "Recovery to any moment: from" in status, status
        assert "backup_guard_binlog_complete{" in guard(path, "metrics")
        assert "Recovery to any moment" in render_html(check_health(load_config(path)))
    run = list_runs(both.backup.storage)[-1]
    assert run.type == "physical" and is_good(run)

    def look(name: str) -> dict:
        with opened(run, tmp_path / name, tmp_path / f"{name}-look") as server:
            return state_of(server)

    out = guard(path, "restore-cluster", "-D", tmp_path / "plain")
    assert "Before you start" in out and "innodb_page_size = " in out
    assert difference(look("plain"), expected) != []
    out = guard(path, "restore-cluster", "-D", tmp_path / "latest", "--to-latest")
    assert "replayed" in out and "stopped it again" in out
    assert difference(look("latest"), expected) == []
    out = guard(path, "restore-cluster", "-D", tmp_path / "latest", "--to-latest", code=1)
    assert "is not empty" in out
    guard(path, "restore-cluster", "-D", tmp_path / "x", "--to-lsn", "0/1", code=2)
    out = guard(path, "restore-server", run.run_id, "--to", "host=x", "--to-latest", code=1)
    assert "restore-cluster" in out
    # Only the copy off-site is left.
    shutil.move(both.backup.storage, tmp_path / "gone")
    fetched = tmp_path / "fetched"
    out = guard(path, "fetch", "--binlog", "-o", fetched, "--identity", keys[1])
    assert "piece(s) of binary log" in out
    there = next(p for p in fetched.iterdir() if (p / "manifest.json").exists())
    args = ["restore-cluster", "--to-position", str(end), "--from", there]
    guard(tmp_path / "no-config.yml", *args, "-D", tmp_path / "fetched-copy")
    assert difference(look("fetched-copy"), expected) == []


def test_an_encrypted_copy(cfg, source, tmp_path):
    source.run("create database app")
    source.run(
        "create table words (id int primary key, w varchar(80))",
        "insert into words values (1, 'Zebra-crossing-4711')",
        database="app",
    )
    key = tmp_path / "secret.key"
    recipients = {"recipients": [generate_key(key)]}
    data = cfg.model_dump(mode="json", exclude_none=True)
    data["restore_test"]["enabled"] = False
    data["physical"] = {"compress": 0, "restore_test": {"enabled": False}}
    data["backup"]["encryption"] = recipients
    keyring.clear()
    blind = Config.model_validate(data)
    run = run_physical_backup(blind)
    assert run.ok, run.data["errors"]
    assert "secret key" in verify_run(run)["not_read"]
    assert files_with(blind.backup.storage, b"Zebra-crossing-4711") == []
    assert (run.path / "data.tar.age").exists()

    data["physical"]["restore_test"]["enabled"] = True
    data["backup"]["encryption"] = {**recipients, "identity_file": str(key)}
    event = do_restore_test(Config.model_validate(data), kind="physical")
    assert event.ok, event.text()
    assert "not_read" not in verify_run(run)
    assert files_with(blind.backup.storage, b"Zebra-crossing-4711") == []

    keyring.clear()
    command = ["-c", str(tmp_path / "none.yml"), "restore-cluster", "--from", str(run.path)]
    command += ["-D", str(tmp_path / "new")]
    assert "--identity" in CliRunner().invoke(main, command).output
    done = CliRunner().invoke(main, [*command, "--identity", str(key)])
    assert done.exit_code == 0, done.output
    assert files_with(tmp_path / "new", b"Zebra-crossing-4711")
