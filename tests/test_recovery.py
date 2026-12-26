"""Recovery to an exact moment, end to end: receive WAL, break something, go back in time."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest

from backup_guard.config import Config
from backup_guard.crypto import generate_key
from backup_guard.cycle import do_cycle, do_push, do_remote_wal_prune, do_restore_test
from backup_guard.manifest import from_iso, list_runs, load_state, save_state, utcnow
from backup_guard.physical import run_physical_backup
from backup_guard.receiver import AnotherReceiver
from backup_guard.recovery_test import run_recovery_test
from backup_guard.remote import RemoteStore, WalStore
from backup_guard.report import render_html
from backup_guard.restore_test import RestoreTestError
from backup_guard.status import check_health, physical_due
from backup_guard.verify import verify_run
from backup_guard.wal import (
    Archive,
    archive_folder,
    backup_end,
    chain_after,
    format_lsn,
    parse_lsn,
    read_partial,
    receiver_state,
)
from backup_guard.wal_receiver import WalReceiver

from .clusters import Cluster, find_bin, free_port
from .test_integration import checks_of, invoke, make_config, write_config
from .test_remote import ENDPOINT, remote  # noqa: F401

pytestmark = pytest.mark.integration


def wal_config(folder, server, scratch=None, wal=None, **physical):
    physical = {"checkpoint": "fast", "compress": 1, "wal": wal or {}, **physical}
    return make_config(folder, server, scratch or server, ("postgres",), physical=physical)


@contextmanager
def receiver(cfg):
    stop = threading.Event()
    thread = threading.Thread(target=WalReceiver(cfg).run, args=(stop,))
    thread.start()
    try:
        yield thread
    finally:
        stop.set()
        thread.join(30)
        assert not thread.is_alive()


def arrived(cfg, server, seconds=30):
    """Wait until everything that the server has written is in the archive."""
    with server.connect() as conn:
        lsn = conn.execute("select pg_current_wal_insert_lsn()::text").fetchone()[0]
        conn.execute("select pg_logical_emit_message(true, 'test', 'x')")
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        state = receiver_state(cfg.backup.storage, cfg.source.key) or {}
        if int(state.get("covered_lsn") or 0) >= parse_lsn(lsn):
            return state
        time.sleep(0.1)
    raise AssertionError(state)


def good_run(cfg):
    run = run_physical_backup(cfg)
    assert run.ok, run.data["errors"]
    assert verify_run(run)["ok"]
    return run


def archive_of(cfg, run) -> Archive:
    return Archive(archive_folder(cfg.backup.storage, backup_end(run).system_id))


@contextmanager
def started(data):
    """Start a recovered cluster and wait until recovery is over."""
    port, log = free_port(), data.parent / f"{data.name}.log"
    ctl = [find_bin() / "pg_ctl", "-D", data]
    silent = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
    options = f"-p {port} -c archive_mode=off"
    done = subprocess.run([*ctl, "-w", "-l", log, "-o", options, "start"], check=False, **silent)
    assert done.returncode == 0, log.read_text()[-3000:]
    try:
        yield SimpleNamespace(port=port, log=log)
    finally:
        subprocess.run([*ctl, "-m", "immediate", "-w", "stop"], check=False, **silent)


def ask(server, copy, sql, promoted=True):
    dsn = server.dsn.replace(f"port={server.port}", f"port={copy.port}")
    with psycopg.connect(dsn, autocommit=True) as conn:
        deadline = time.monotonic() + 60
        while promoted and conn.execute("select pg_is_in_recovery()").fetchone()[0]:
            assert time.monotonic() < deadline, copy.log.read_text()[-3000:]
            time.sleep(0.1)
        return conn.execute(sql).fetchone()


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    if os.geteuid() == 0:
        pytest.skip("PostgreSQL does not run as root")
    root = tmp_path_factory.mktemp("recovery")
    # Small segments: many files without writing gigabytes.
    server = Cluster(root, "live", initdb=("--data-checksums", "--wal-segsize=1"))
    yield server
    server.stop()


@pytest.fixture(scope="module")
def story(tmp_path_factory, server):
    """A backup, good work, an accident, and more work. Tests go back to before the accident."""
    folder = tmp_path_factory.mktemp("story")
    os.environ["SOURCE_PW"] = "test-only-password"
    cfg = wal_config(folder, server)
    it = SimpleNamespace(cfg=cfg, folder=folder, path=write_config(folder, cfg))
    with receiver(cfg), server.connect() as conn:
        conn.execute("create table work (id int, pad text)")
        arrived(cfg, server)
        it.run = good_run(cfg)
        conn.execute("insert into work select g, repeat('x', 500) from generate_series(1, 9000) g")
        time.sleep(1.2)
        it.time, it.lsn = conn.execute(
            "select clock_timestamp(), pg_current_wal_insert_lsn()::text"
        ).fetchone()
        conn.execute("select pg_create_restore_point('before the accident')")
        time.sleep(0.2)
        conn.execute("delete from work")
        conn.execute("select pg_switch_wal()")
        conn.execute("insert into work select g, 'later' from generate_series(1, 77) g")
        it.state = arrived(cfg, server)
    return it


def recovered(story, tmp_path, *args, code=0):
    new = tmp_path / "new"
    return new, invoke(story.path, "restore-cluster", "-D", str(new), *args, code=code)


@pytest.mark.parametrize("how", ["time", "lsn", "name", "latest"])
def test_go_back_to(story, server, tmp_path, how):
    goal = {
        "time": ["--to-time", story.time.isoformat()],
        "lsn": ["--to-lsn", story.lsn],
        "name": ["--to-name", "before the accident"],
        "latest": ["--to-latest"],
    }[how]
    new, output = recovered(story, tmp_path, *goal)
    assert "WAL file(s) follow this backup" in output and "It replays the WAL first" in output
    with started(new) as copy:
        rows = ask(server, copy, "select count(*), count(distinct length(pad)) from work")
        assert rows == ((77, 1) if how == "latest" else (9000, 1))
        assert ask(server, copy, "select timeline_id from pg_control_checkpoint()") == (2,)


def test_stay_read_only_at_that_moment(story, server, tmp_path):
    new, output = recovered(story, tmp_path, "--to-time", story.time.isoformat(), "--pause")
    assert "pg_wal_replay_resume" in output
    with started(new) as copy:
        deadline = time.monotonic() + 60
        while "pausing at the end of recovery" not in copy.log.read_text():
            assert time.monotonic() < deadline, copy.log.read_text()
            time.sleep(0.1)
        rows = "select count(*), pg_is_in_recovery() from work"
        assert ask(server, copy, rows, promoted=False) == (9000, True)
        ask(server, copy, "select pg_wal_replay_resume()", promoted=False)
        assert ask(server, copy, "select count(*) from work") == (9000,)


@pytest.mark.parametrize(
    ("goal", "answer"),
    [
        (["--to-time", "2001-01-01 00:00Z"], "no good physical backup was finished before"),
        (["--to-time", "2099-01-01 00:00Z"], "the WAL does not reach 2099-01-01"),
        (["--to-lsn", "0/100"], "no good physical backup was finished before 0/100"),
        (["--to-lsn", "FF/100"], "the WAL ends at 0/"),
        (["--to-name", "never"], "no restore point named 'never'"),
        (["--to-latest", "--timeline", "7"], "timeline 7 does not come from"),
    ],
)
def test_what_cannot_be_reached_is_said_at_once(story, tmp_path, goal, answer):
    new, output = recovered(story, tmp_path, *goal, code=1)
    assert answer in output and not new.exists()


def test_a_backup_from_after_the_moment(story, tmp_path):
    early = (from_iso(story.run.data["started_at"]) - timedelta(minutes=1)).isoformat()
    output = recovered(story, tmp_path, story.run.run_id, "--to-time", early, code=1)[1]
    assert "start from an older one" in output
    output = recovered(story, tmp_path, story.run.run_id, "--to-lsn", "0/100", code=1)[1]
    assert "0/100 is before the end of backup" in output


def test_wrong_options(story, tmp_path):
    for args, answer in (
        (["--to-latest", "--to-name", "x"], "choose one of"),
        (["--to-time", "2026-12-25 14:05"], "which time zone?"),
        (["--to-time", "yesterday"], "not a time"),
        (["--to-lsn", "12"], "not a WAL position"),
        (["--timeline", "2"], "--timeline needs"),
        (["--to-latest", "--pause"], "--pause needs"),
    ):
        assert answer in recovered(story, tmp_path, *args, code=2)[1]


def copy_of(story, tmp_path):
    """The storage folder of the story, to be damaged."""
    shutil.copytree(story.cfg.backup.storage, tmp_path / "backups")
    data = story.cfg.model_dump(mode="json", exclude_none=True)
    data["backup"]["storage"] = str(tmp_path / "backups")
    cfg = type(story.cfg).model_validate(data)
    cfg = cfg.model_copy(deep=True)
    path = write_config(tmp_path, cfg)
    return SimpleNamespace(cfg=cfg, path=path, run=list_runs(tmp_path / "backups")[0])


@pytest.mark.usefixtures("plain_files")
def test_a_damaged_segment(story, tmp_path):
    it = copy_of(story, tmp_path)
    archive = archive_of(it.cfg, it.run)
    name, path = chain_after(it.run, archive).files[2]
    path.write_bytes(path.read_bytes()[:-100])
    output = recovered(it, tmp_path, "--to-latest", code=1)[1]
    assert f"{name}.gz: damaged" in output and not (tmp_path / "new").exists()
    # What lies before it can still be reached.
    first = chain_after(it.run, archive).first
    recovered(it, tmp_path, "--to-lsn", format_lsn(first * archive.size + archive.size // 2))


def test_a_hole(story, server, tmp_path):
    it = copy_of(story, tmp_path)
    name, path = chain_after(it.run, archive_of(it.cfg, it.run)).files[2]
    path.unlink()
    output = recovered(it, tmp_path, "--to-time", story.time.isoformat(), code=1)[1]
    assert f"{name} is missing" in output
    status = invoke(it.path, "status", code=1)
    assert f"has a hole at {name}" in status
    # Everything up to the hole is still there, if that is what is asked for.
    new, output = recovered(it, tmp_path, "--to-latest")
    with started(new) as copy:
        assert ask(server, copy, "select count(*) from work") == (0,)


def test_the_newest_moment_without_later_transactions(story, server, tmp_path):
    """PostgreSQL alone would refuse: it saw no transaction from after the time."""
    until = from_iso(story.state["covered_until"]).isoformat()
    new, output = recovered(story, tmp_path, "--to-time", until)
    assert "nothing was committed" in output or "last transaction before it" in output
    with started(new) as copy:
        assert ask(server, copy, "select count(*) from work") == (77,)


def test_the_very_last_position(story, server, tmp_path):
    archive = archive_of(story.cfg, story.run)
    chain = chain_after(story.run, archive)
    end = (chain.first + len(chain.files)) * chain.size + len(read_partial(chain.partial[1]))
    new, _ = recovered(story, tmp_path, "--to-lsn", format_lsn(end))
    with started(new) as copy:
        assert ask(server, copy, "select count(*) from work") == (77,)


def test_a_new_tablespace_is_never_replayed_into_use(server, tmp_path, monkeypatch):
    monkeypatch.setenv("SOURCE_PW", "test-only-password")
    place = tmp_path / "fast disk"
    place.mkdir()
    cfg = wal_config(tmp_path, server, wal={"slot": "other"})
    path = write_config(tmp_path, cfg)
    it = SimpleNamespace(path=path)
    try:
        with receiver(cfg), server.connect() as conn:
            arrived(cfg, server)
            good_run(cfg)
            time.sleep(1.2)
            before = conn.execute("select clock_timestamp()").fetchone()[0]
            conn.execute(f"create tablespace later location '{place}'")
            conn.execute("create table there tablespace later as select 1 as one")
            arrived(cfg, server)
        files = {p: p.stat().st_mtime_ns for p in place.rglob("*")}
        output = recovered(it, tmp_path, "--to-latest", code=1)[1]
        assert f"a tablespace in {place} was created" in output and "not empty" in output
        assert not (tmp_path / "new").exists()
        new, _ = recovered(it, tmp_path, "--to-time", before.isoformat())
        with started(new) as copy:
            assert ask(server, copy, "select count(*) from pg_class")[0] > 0
        assert files == {p: p.stat().st_mtime_ns for p in place.rglob("*")}
    finally:
        with server.connect() as conn:
            conn.execute("drop table if exists there")
            conn.execute("drop tablespace if exists later")
            conn.execute("select pg_drop_replication_slot('other')")


# ----------------------------------------------------------------------------- the test of it all


@pytest.fixture
def own(tmp_path, server, monkeypatch):
    """A config with a replication slot of its own, and a database to break."""
    monkeypatch.setenv("SOURCE_PW", "test-only-password")
    slot = f"s{abs(hash(str(tmp_path))) % 10**9}"
    yield lambda **wal: wal_config(tmp_path, server, wal={"slot": slot, **wal})
    with server.connect() as conn:
        deadline = time.monotonic() + 20
        gone = "select pg_drop_replication_slot(slot_name) from pg_replication_slots"
        while conn.execute(f"{gone} where slot_name = %s and not active", (slot,)).rowcount < 1:
            exists = "select 1 from pg_replication_slots where slot_name = %s"
            if not conn.execute(exists, (slot,)).fetchone():
                break
            assert time.monotonic() < deadline
            time.sleep(0.1)


@contextmanager
def busy(server, table):
    """Somebody who writes all the time."""
    stop = threading.Event()

    with server.connect() as conn:
        conn.execute(f"create table {table} (id serial primary key, pad text)")

    def write():
        with server.connect() as conn:
            while not stop.is_set():
                with conn.transaction():
                    conn.execute(f"insert into {table} (pad) select repeat('y', 200)")
                    conn.execute(f"update {table} set pad = pad || 'z' where id = lastval()")

    threads = [threading.Thread(target=write) for _ in range(4)]
    for thread in threads:
        thread.start()
    try:
        yield
    finally:
        stop.set()
        for thread in threads:
            thread.join()


def test_recovery_test_while_the_server_is_busy(own, server, tmp_path):
    cfg = own()
    with receiver(cfg), busy(server, "stream"):
        arrived(cfg, server)
        run = good_run(cfg)
        time.sleep(1)
        result = run_recovery_test(cfg, run)
    assert result["ok"], result
    moment = load_state(cfg.backup.storage, cfg.source.key, "wal-moment")
    assert moment["exact"]
    assert "public.stream" in moment["databases"]["postgres"]["tables"]
    assert "same rows as on the server" in checks_of(result, "postgres")["same data"]["detail"]
    assert moment["databases"]["postgres"]["tables"]["public.stream"][0] > 100
    assert "stopped at" in checks_of(result, "whole cluster")["recovery"]["detail"]
    assert {p.name for p in cfg.backup.storage.iterdir()} == {run.run_id, "state", "wal"}


def test_recovery_test_notices_other_data(own, server, monkeypatch):
    from backup_guard import recovery_test

    def lie(*args):
        moment = record(*args)
        tables = moment["databases"]["postgres"]["tables"]
        tables["public.fixed"][1] = "1"  # the same number of rows, other contents
        tables["public.never"] = [1, "1"]
        return moment

    record = recovery_test.record_moment
    monkeypatch.setattr(recovery_test, "record_moment", lie)
    with server.connect() as conn:
        conn.execute("create table fixed as select g from generate_series(1, 10) g")
    cfg = own()
    with receiver(cfg):
        arrived(cfg, server)
        good_run(cfg)
        output = invoke(
            write_config(cfg.backup.storage.parent, cfg), "restore-test", "--wal", code=1
        )
    assert "public.fixed: 10 rows, but other contents" in output
    assert "public.never: missing" in output


def test_recovery_test_without_a_receiver(own, server):
    cfg = own()
    with receiver(cfg):
        arrived(cfg, server)
        run = good_run(cfg)
    with pytest.raises(RestoreTestError, match="has not arrived"):
        run_recovery_test(cfg, run, arrival=2)


def test_a_receiver_that_was_killed(own, server, tmp_path):
    """Nothing is lost, and the receiver that was left behind is ended."""
    cfg = own()
    path = write_config(tmp_path, cfg)
    command = [sys.executable, "-m", "backup_guard.cli", "-c", str(path), "receive-wal"]
    first = subprocess.Popen(command)
    try:
        arrived(cfg, server)
        run = good_run(cfg)
    finally:
        first.kill()
        first.wait()
    left = any(cfg.wal.slot in p.read_text() for p in Path("/proc").glob("[0-9]*/cmdline"))
    with server.connect() as conn:
        conn.execute("create table if not exists survived (i int)")
        for _ in range(4):
            conn.execute("insert into survived values (1)")
            conn.execute("select pg_switch_wal()")
    second = subprocess.Popen(command)
    try:
        arrived(cfg, server)
        chain = chain_after(run, archive_of(cfg, run))
        assert len(chain.files) >= 4 and not chain.missing
        # A second one for the same archive keeps out of the way.
        third = WalReceiver(cfg)
        with pytest.raises(AnotherReceiver, match="another process is receiving"):
            third._receive(threading.Event())
    finally:
        second.terminate()
        assert second.wait(30) == 0
    assert left, "pg_receivewal should have outlived its parent, or this tests nothing"


@pytest.fixture
def alone(tmp_path, monkeypatch):
    """A server without anybody else's replication slots."""
    monkeypatch.setenv("SOURCE_PW", "test-only-password")
    server = Cluster(tmp_path, "alone", initdb=("--wal-segsize=1",))
    yield server
    server.stop()


def test_the_server_has_let_go(alone, tmp_path):
    """The slot is gone and its WAL too: say so, begin again, and ask for a new backup."""
    server = alone
    cfg = wal_config(tmp_path, server)
    with receiver(cfg):
        arrived(cfg, server)
        run = good_run(cfg)
        arrived(cfg, server)
    with server.connect() as conn:
        conn.execute("select pg_drop_replication_slot(%s)", (cfg.wal.slot,))
        for _ in range(130):  # more than wal_keep_size and max_wal_size hold on to
            conn.execute("select pg_logical_emit_message(true, 'x', 'x'), pg_switch_wal()")
        conn.execute("checkpoint")
        conn.execute("checkpoint")
    with receiver(cfg):
        arrived(cfg, server)
        health = check_health(cfg)
        assert health.wal.missing and physical_due(cfg, health.kinds["physical"], wal=health.wal)
        assert any("has a hole at" in p for p in health.problems), health.problems
        assert "began_again_at" in receiver_state(cfg.backup.storage, cfg.source.key)
        again = good_run(cfg)
        arrived(cfg, server)
        health = check_health(cfg)
        assert not health.wal.missing and health.problems == ["no good backup exists"]
        assert health.wal.since == from_iso(again.data["consistent_at"])
    assert chain_after(run, archive_of(cfg, run)).missing


def test_follow_a_new_timeline(alone, tmp_path):
    """The server is itself recovered, and goes on under a new timeline."""
    from backup_guard.recovery import Goal, make_plan

    live = alone
    cfg = wal_config(tmp_path, live)
    with receiver(cfg), live.connect() as conn:
        arrived(cfg, live)
        run = good_run(cfg)
        conn.execute("create table t as select generate_series(1, 100) i")
        conn.execute("select pg_switch_wal()")
        conn.execute("insert into t values (101)")
        arrived(cfg, live)
    # Crash, then go on in recovery mode: what a failover does to the numbers.
    live.stop()
    (live.data / "recovery.signal").touch()
    with (live.data / "postgresql.auto.conf").open("a") as conf:
        conf.write("restore_command = 'false'\nrecovery_target_timeline = 'current'\n")
    live.start()
    with receiver(cfg), live.connect() as conn:
        deadline = time.monotonic() + 60
        while conn.execute("select pg_is_in_recovery()").fetchone()[0]:
            assert time.monotonic() < deadline
            time.sleep(0.1)
        conn.execute("insert into t values (102)")
        conn.execute("select pg_switch_wal()")
        conn.execute("insert into t values (103)")
        state = arrived(cfg, live)
    assert state["timeline"] == 2
    archive = archive_of(cfg, run)
    chain = chain_after(run, archive)
    assert chain.timeline == 2 and not chain.missing
    assert {name[:8] for name, _ in chain.files} == {"00000001", "00000002"}
    plan = make_plan(run, archive, Goal(), find_bin() / "pg_waldump", tmp_path)
    assert plan.settings["recovery_target_timeline"] == "2"
    path = write_config(tmp_path, cfg)
    invoke(path, "restore-cluster", "-D", str(tmp_path / "new"), "--to-latest")
    with started(tmp_path / "new") as copy:
        assert ask(live, copy, "select count(*), max(i) from t") == (103, 103)
        assert ask(live, copy, "select timeline_id from pg_control_checkpoint()") == (3,)


def test_schedule_and_cycle(own, server, scratch, tmp_path):
    """All of it together, as a user would run it."""
    cfg = own()
    cfg.restore_test.target = scratch.dsn
    with receiver(cfg), busy(server, "daily"):
        arrived(cfg, server)
        first = do_cycle(cfg)
        assert first.ok, first.text()
        assert "recovered to" in first.text()
        assert do_cycle(cfg).ok  # nothing is due but the dump
        # A week later: the test comes first, and uses all the WAL.
        for kind in ("restore-test.wal", "restore-test.physical"):
            data = load_state(cfg.backup.storage, cfg.source.key, kind)
            if data:
                data["finished_at"] = "2020-01-01T00:00:00+00:00"
                save_state(cfg.backup.storage, cfg.source.key, kind, data)
        second = do_cycle(cfg)
        assert "recovered to" in second.text()
        # More physical backups, of which two are kept. The WAL before them may go.
        for _ in range(3):
            time.sleep(1.1)
            good_run(cfg)
        assert do_restore_test(cfg, kind="physical").ok  # so that no older one has to stay
        before = len(archive_of(cfg, list_runs(cfg.backup.storage)[-1]).files)
        path = write_config(tmp_path, cfg)
        assert "would delete" in invoke(path, "prune", "--dry-run")
        output = invoke(path, "prune")
        assert "WAL file(s)" in output
        runs = [r for r in list_runs(cfg.backup.storage) if r.type == "physical"]
        archive = archive_of(cfg, runs[-1])
        assert len(archive.files) < before
        assert min(map(archive.number, archive.files)) == backup_end(runs[0]).start_lsn >> 20
        assert not chain_after(runs[0], archive).missing
        text = invoke(path, "status")
        assert "Recovery to any moment: from" in text and "Last recovery test: passed" in text
        for name in ("wal_received_timestamp", "wal_complete", "last_recovery_test_success"):
            assert f"backup_guard_{name}" in invoke(path, "metrics")
        assert "WAL is being received through slot" in invoke(path, "doctor", code=1)
    assert "until" in render_html(check_health(cfg))
    late = utcnow() + timedelta(minutes=16)
    problems = check_health(cfg, late).problems
    assert any("WAL was last complete" in p for p in problems), problems


@pytest.mark.skipif(not ENDPOINT, reason="BACKUP_GUARD_TEST_S3_ENDPOINT is not set")
@pytest.mark.parametrize("sealed", [False, True])
def test_everything_is_lost_but_the_bucket(alone, remote, tmp_path, sealed):  # noqa: F811
    """Server and backup server are gone. Bring back the backup and the WAL, and go back in time."""
    server = alone
    key = tmp_path / "secret.key"
    if sealed:
        remote["encryption"] = {"recipients": [generate_key(key)]}
    data = wal_config(tmp_path, server, wal={"offsite_every": "1s"}).model_dump(
        mode="json", exclude_none=True
    )
    cfg = Config.model_validate({**data, "remote": remote})
    path = write_config(tmp_path, cfg)
    with receiver(cfg), server.connect() as conn:
        arrived(cfg, server)
        run = good_run(cfg)
        event, _ = do_push(cfg)
        assert event.ok, event.text()
        conn.execute("create table t as select g from generate_series(1, 500) g")
        time.sleep(1.1)
        moment = conn.execute("select clock_timestamp()").fetchone()[0]
        time.sleep(0.1)
        conn.execute("drop table t")
        conn.execute("select pg_switch_wal()")
        conn.execute("create table last_words (i int)")
        arrived(cfg, server)
        store = WalStore(cfg, archive_of(cfg, run).folder)
        deadline = time.monotonic() + 40
        while True:  # all finished segments, and the beginning of the unfinished one
            chain = chain_after(run, archive_of(cfg, run))
            store.refresh()
            wanted = {f"{name}.gz" for name, _ in chain.files} | {f"{chain.partial[0]}.gz.partial"}
            if wanted <= set(store.known):
                break
            assert time.monotonic() < deadline, wanted - set(store.known)
            time.sleep(0.5)
        time.sleep(3)
    sealed = sealed or bool(cfg.backup.encryption)
    assert all(k.endswith(".age") == sealed for k, _ in store.known.values())
    health = check_health(cfg)
    assert health.wal.offsite_at and not health.wal.offsite_error

    lost = tmp_path / "lost"
    (tmp_path / "backups").rename(lost)
    identity = ["--identity", str(key)] if key.exists() else []
    output = invoke(path, "fetch", "--wal", "-o", str(tmp_path / "back"), *identity)
    assert "WAL file(s)" in output
    fetched = str(tmp_path / "back" / run.run_id)
    for goal, sql in (
        (["--to-time", moment.isoformat()], "select count(*) from t"),
        (["--to-latest"], "select 500 where to_regclass('last_words') is not null"),
    ):
        new = tmp_path / f"new{goal[0]}"
        invoke(path, "restore-cluster", "--from", fetched, "-D", str(new), *goal)
        with started(new) as copy:
            assert ask(server, copy, sql) == (500,)

    # When the backup is gone from the bucket and a newer one is there, its WAL goes too.
    lost.rename(tmp_path / "backups")
    with receiver(cfg):
        arrived(cfg, server)
        good_run(cfg)
        arrived(cfg, server)
        assert do_push(cfg)[0].ok
    remote_store = RemoteStore(cfg)
    remote_store.delete(run.run_id, remote_store.list())
    before = set(store.known)
    count, errors = do_remote_wal_prune(cfg)
    store.refresh()
    assert count and not errors and before - set(store.known)


def test_an_ordinary_user_can_do_all_of_it(alone, tmp_path):
    """With the rights that the README gives, and no more."""
    with alone.connect() as conn:
        conn.execute("create role backup_user login replication password 'test-only-password'")
        conn.execute("grant pg_read_all_data to backup_user")
        conn.execute("create table t as select generate_series(1, 9) i")
    cfg = wal_config(tmp_path, alone)
    cfg.source.user = "backup_user"
    with receiver(cfg):
        arrived(cfg, alone)
        run = good_run(cfg)
        result = run_recovery_test(cfg, run)
    assert result["ok"], result
    assert "with the same rows" in checks_of(result, "postgres")["same data"]["detail"]
    with receiver(cfg):  # and a slot that is already there
        arrived(cfg, alone)
