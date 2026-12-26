"""Incremental physical backups: which one builds on which, and whether they can be put together."""

from __future__ import annotations

import json
import os
import shutil
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from backup_guard import incremental
from backup_guard.config import Config, RetentionConfig
from backup_guard.cycle import do_backup, do_prune, do_push, do_remote_test, do_restore_test
from backup_guard.incremental import choose_basis, read_chain, summaries_problem, was_refused
from backup_guard.manifest import Run, ancestors, is_good, link_chains, list_runs, save_state
from backup_guard.physical import ArchiveError, run_physical_backup
from backup_guard.physical_test import run_physical_test
from backup_guard.recovery_test import run_recovery_test
from backup_guard.remote import RemoteError, RemoteStore
from backup_guard.retention import apply_prune, plan_prune
from backup_guard.status import check_health
from backup_guard.tools import ToolError
from backup_guard.verify import verify_run
from backup_guard.wal import MOMENT_TEST

from .clusters import PASSWORD, Cluster, find_bin, free_port
from .conftest import make_run
from .test_integration import checks_of, invoke, make_config, write_config
from .test_recovery import arrived, ask, receiver, started
from .test_remote import config as bucket_config
from .test_remote import keys, needs_s3, remote  # noqa: F401

integration = pytest.mark.integration
# ruff: noqa: F811

NOW = datetime(2026, 12, 20, 2, 0, tzinfo=timezone.utc)
FACTS = {"system_identifier": "7", "server_major": 17, "data_checksums": "on"}


def day(number: float) -> datetime:
    return NOW + timedelta(days=number)


def copy_of(storage: Path, when: datetime, parent: Run | None = None, **kwargs) -> Run:
    run = make_run(storage, when, kind="physical", **kwargs)
    run.data.update(FACTS)
    if parent:
        run.data["incremental_of"] = parent.run_id
    run.save()
    return run


def chain_in(storage: Path, days: int, start: float = 0, **kwargs) -> list[Run]:
    """A full backup and one incremental each day after it."""
    chain: list[Run] = []
    for number in range(days):
        chain.append(copy_of(storage, day(start + number), chain[-1] if chain else None, **kwargs))
    return chain


def config(storage: Path, **physical) -> Config:
    physical = {"every": "1d", "full_every": "1w", **physical}
    return Config.model_validate(
        {"source": {"host": "localhost"}, "backup": {"storage": str(storage)}, "physical": physical}
    )


# ----------------------------------------------------------------------------- the config


def test_full_ones_have_to_be_rarer(storage):
    with pytest.raises(ValueError, match="full_every has to be longer than every"):
        config(storage, every="1w", full_every="7d")
    for engine in ("mysql", "mariadb"):
        with pytest.raises(ValueError, match="full_every is for PostgreSQL"):
            Config.model_validate(
                {
                    "source": {"engine": engine},
                    "backup": {"storage": str(storage)},
                    "physical": {"every": "1d", "full_every": "1w"},
                }
            )


# ----------------------------------------------------------------------------- what to build on


def basis(storage, now=4.0, facts=FACTS, problem=None, **physical):
    chosen = choose_basis(config(storage, **physical), facts, problem, day(now))
    return chosen.parent.run_id if chosen.parent else None, chosen.why_full


def test_each_builds_on_the_one_before(storage):
    assert basis(storage) == (None, "there is none yet")
    chain = chain_in(storage, 3)
    assert basis(storage, 3) == (chain[-1].run_id, None)
    # A failed attempt in between changes nothing.
    copy_of(storage, day(3), status="failed")
    assert basis(storage, 4) == (chain[-1].run_id, None)
    assert basis(storage, 4, full_every=None, every="1d") == (None, None)


def test_a_full_one_when_the_last_one_is_old(storage):
    chain = chain_in(storage, 7)
    assert basis(storage, 6.9)[0] == chain[-1].run_id
    assert basis(storage, 7) == (None, "the last full one is 7d 0h old")
    early = 7 - 10 / 1440  # a cycle that starts a few minutes early
    assert basis(storage, early)[0] is None


def test_a_full_one_when_the_clock_was_set_back(storage):
    chain = chain_in(storage, 3)
    said = f"backup {chain[2].run_id} is dated in the future"
    assert basis(storage, 1.5) == (None, said)


@pytest.mark.parametrize(
    ("spoil", "why"),
    [
        (lambda s, c: (c[0].path / "app.dump").unlink(), "are missing"),
        (lambda s, c: change(c[1], verify={"ok": False}), "is not good"),
        (lambda s, c: shutil.rmtree(c[1].path), "is not good"),
        (lambda s, c: change(c[1], restore_test={"ok": False}), "the restore test of backup"),
        (lambda s, c: change(c[2], system_identifier="8"), "of another server"),
        (lambda s, c: change(c[2], server_major=16), "of another server"),
        (lambda s, c: change(c[2], data_checksums="off"), "checksums were turned"),
        (lambda s, c: change(c[2], data_checksums=None), "before 0.8"),
        (
            lambda s, c: save_state(
                s, c[0].source_key, MOMENT_TEST, {"ok": False, "run_id": c[1].run_id}
            ),
            "the recovery test of backup",
        ),
    ],
)
def test_a_full_one_when_anything_is_wrong(storage, spoil, why):
    chain = chain_in(storage, 3)
    spoil(storage, chain)
    parent, said = basis(storage, 3)
    assert parent is None and why in said


def change(run: Run, **values) -> None:
    for name, value in values.items():
        if value is None:
            run.data.pop(name)
        else:
            run.data[name] = value
    run.save()


def test_which_servers_can(storage):
    assert "PostgreSQL 16 has no incremental backups" in summaries_problem(16, None)
    assert "summarize_wal is off" in summaries_problem(17, "off")
    assert summaries_problem(18, "on") is None
    chain_in(storage, 2)
    assert basis(storage, 2, problem="summarize_wal is off") == (None, "summarize_wal is off")


def test_what_calls_for_a_full_one():
    refused = ToolError(
        "pg_basebackup failed (exit code 1): pg_basebackup: error: could not initiate base backup: "
        "ERROR:  WAL summaries are required on timeline 1 from 0/1 to 0/2, but none exist"
    )
    assert was_refused(refused).startswith("WAL summaries are required on timeline 1")
    for text in ("could not write to file: No space left on device", "timed out", "SSL error"):
        assert was_refused(ToolError(text)) is None


# ----------------------------------------------------------------------------- one bad link


def test_a_chain_is_as_good_as_its_weakest_link(storage):
    chain = chain_in(storage, 4)
    other = chain_in(storage, 2, start=10)
    change(chain[1], verify={"ok": False, "problems": ["app.dump: checksum does not match"]})
    runs = list_runs(storage)
    assert [is_good(r) for r in runs] == [True, False, False, False, True, True]
    assert runs[2].broken == f"it needs backup {chain[1].run_id}, which is not good"
    assert [r.run_id for r in ancestors(runs[3], runs)] == [r.run_id for r in chain[:3]]
    # Reported once, not once for each that builds on it.
    problems = check_health(config(storage), day(11)).problems
    assert [p for p in problems if chain[1].run_id in p] == [
        f"physical run {chain[1].run_id} failed verification: app.dump: checksum does not match"
    ]
    assert not any(chain[2].run_id in p for p in problems)

    shutil.rmtree(chain[1].path)
    problems = check_health(config(storage), day(11)).problems
    said = f"physical run {chain[2].run_id} cannot be restored: it needs backup {chain[1].run_id}"
    assert any(said in p for p in problems), problems
    assert is_good(list_runs(storage)[-1]) and other


def test_the_newest_one_with_a_missing_beginning(storage):
    chain = chain_in(storage, 2)
    shutil.rmtree(chain[0].path)
    problems = check_health(config(storage), day(1.1)).problems
    assert any("is not good: it needs backup" in p for p in problems), problems
    assert "no good physical backup exists" in problems


@pytest.mark.parametrize("parent", ["../../etc", "2026-12-30T020000Z", "2026-12-20T020000Z", "x"])
def test_a_manifest_that_lies_about_its_parent(storage, parent):
    run = copy_of(storage, day(0))
    change(run, incremental_of=parent)
    link_chains([run])
    assert not is_good(run)
    with pytest.raises(ArchiveError, match="names no earlier backup"):
        read_chain(run)


def test_a_missing_parent_is_named(storage):
    chain = chain_in(storage, 3)
    assert [r.run_id for r in read_chain(chain[2])] == [r.run_id for r in chain]
    shutil.rmtree(chain[0].path)
    with pytest.raises(ArchiveError, match=f"backup {chain[0].run_id}, which it builds on"):
        read_chain(chain[2])


# ----------------------------------------------------------------------------- cleaning up


def test_nothing_that_is_needed_is_deleted(storage):
    chain = chain_in(storage, 5)
    policy = RetentionConfig(keep_last=1, daily=0, weekly=0, monthly=0)
    plan = plan_prune(list_runs(storage), policy, day(5))
    assert plan.delete == []
    assert plan.kept_because(chain[0].run_id) == [f"needed by {chain[4].run_id}"]
    # A new full one sets the old chain free, and those that need others go first.
    copy_of(storage, day(7))
    plan = plan_prune(list_runs(storage), policy, day(8))
    assert [r.run_id for r, _ in plan.delete] == [r.run_id for r in reversed(chain)]


def test_a_week_is_kept_as_one_full_backup(storage):
    weeks = [chain_in(storage, 7, start=7 * n + 1) for n in range(4)]  # from a Monday on
    policy = RetentionConfig(keep_last=2, daily=0, weekly=3, monthly=0)
    plan = plan_prune(list_runs(storage), policy, day(29))
    kept = {weeks[1][0].run_id, weeks[2][0].run_id, *(r.run_id for r in weeks[3])}
    assert set(plan.keep) == kept
    # Full ones alone: the newest of each week, as ever.
    for run in list_runs(storage):
        run.data.pop("incremental_of", None)
        run.save()
    plan = plan_prune(list_runs(storage), policy, day(29))
    assert set(plan.keep) == {week[6].run_id for week in weeks[1:]} | {weeks[3][5].run_id}


def test_what_cannot_be_deleted_keeps_its_beginning(storage, monkeypatch):
    chain = chain_in(storage, 4)
    copy_of(storage, day(7))
    policy = RetentionConfig(keep_last=1, daily=0, weekly=0, monthly=0)

    def refuse(run):
        if run.run_id == chain[2].run_id:
            raise OSError("in use")
        shutil.rmtree(run.path)

    monkeypatch.setattr("backup_guard.retention.delete_run", refuse)
    deleted, errors = apply_prune(plan_prune(list_runs(storage), policy, day(8)))
    assert deleted == [chain[3].run_id] and len(errors) == 1
    assert all(is_good(r) for r in list_runs(storage))


def test_random_histories_never_keep_half_a_chain(storage):
    import random

    rng = random.Random(8)
    for _ in range(60):
        shutil.rmtree(storage)
        storage.mkdir()
        parent = None
        for number in range(rng.randrange(2, 25)):
            fails = rng.random() < 0.1
            parent = parent if rng.random() < 0.8 else None
            run = copy_of(storage, day(number), parent, status="failed" if fails else "ok")
            if not fails:
                parent = run
        policy = RetentionConfig(
            keep_last=rng.randrange(1, 3), daily=rng.randrange(4), weekly=rng.randrange(3)
        )
        before = {r.run_id for r in list_runs(storage) if is_good(r)}
        apply_prune(plan_prune(list_runs(storage), policy, day(26)))
        left = list_runs(storage)
        assert not [r.broken for r in left if r.broken]
        assert not before or any(is_good(r) for r in left)


def test_delete_asks_first(storage, tmp_path):
    chain = chain_in(storage, 3)
    path = write_config(tmp_path, config(storage))
    out = invoke(path, "delete", chain[0].run_id, "--yes", code=1)
    assert f"{chain[1].run_id}, {chain[2].run_id} cannot be restored without" in out
    invoke(path, "delete", chain[0].run_id, "--yes", "--force")
    assert not chain[0].path.exists()
    out = invoke(path, "restore-cluster", chain[2].run_id, "-D", tmp_path / "new", code=1)
    assert f"is not good (it needs backup {chain[1].run_id}, which is not good)" in out


def test_the_list_says_which_hold_only_changes(storage, tmp_path):
    chain = chain_in(storage, 2)
    path = write_config(tmp_path, config(storage))
    lines = invoke(path, "list").splitlines()
    assert "physical" in lines[0] and "changes" in lines[1]
    assert json.loads(invoke(path, "list", "--json"))[1]["incremental_of"] == chain[0].run_id
    assert "changes" in invoke(path, "status", code=1)


# ----------------------------------------------------------------------------- off-site


@needs_s3
def test_offsite_copies_go_and_come_as_a_chain(storage, tmp_path, remote, keys):
    remote["encryption"] = {"recipients": [keys[0]], "identity_file": str(keys[1])}
    remote["physical_retention"] = {"keep_last": 1, "daily": 0, "weekly": 0, "monthly": 0}
    now = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(days=9)
    chain = [copy_of(storage, now)]
    for number in range(1, 4):
        chain.append(copy_of(storage, now + timedelta(days=number), chain[-1]))
    for run in chain:  # not real archives, so nothing looks into them
        run.data["type"] = "logical"
        run.files[0]["kind"] = "file"
        run.save()
    cfg = bucket_config(storage, remote)
    event, _ = do_push(cfg, chain[1].run_id)
    assert event.ok, event.details
    store = RemoteStore(cfg)
    assert [r.run_id for r in store.list().runs] == [r.run_id for r in chain[:2]]
    # The rest: the newest one matters most, but never before what it needs.
    pending = store.pending(list_runs(storage), store.list())
    assert [r.run_id for r in pending] == [chain[2].run_id, chain[3].run_id]
    assert do_push(cfg)[0].ok
    assert all(is_good(r) for r in store.list().runs)

    fetched = store.fetch(chain[2].run_id, tmp_path / "back")
    assert {p.name for p in (tmp_path / "back").iterdir()} == {r.run_id for r in chain[:3]}
    assert fetched.run_id == chain[2].run_id
    store.fetch(chain[3].run_id, tmp_path / "back")  # what is there already is used
    with pytest.raises(RemoteError, match="already exists"):
        store.fetch(chain[3].run_id, tmp_path / "back")

    store.delete(chain[1].run_id, store.list())
    runs = store.list().runs
    assert [is_good(r) for r in runs] == [True, False, False]
    with pytest.raises(RemoteError):
        store.fetch(chain[3].run_id, tmp_path / "again")
    again = store.pending(list_runs(storage), store.list())
    assert [r.run_id for r in again] == [chain[1].run_id]
    assert do_push(cfg)[0].ok and all(is_good(r) for r in store.list().runs)


@needs_s3
def test_a_hostile_manifest_off_site(storage, tmp_path, remote):
    cfg = bucket_config(storage, remote)
    store = RemoteStore(cfg)
    for bad in ("../../x", "2099-01-01T000000Z", ["x"]):
        data = {
            "run_id": "2026-12-20T020000Z",
            "incremental_of": bad,
            "files": [{"name": "a", "plain": "a", "size": 1, "sha256": "x"}],
        }
        key = store._key("2026-12-20T020000Z", "manifest.json")
        store.client.put_object(Bucket=store.bucket, Key=key, Body=json.dumps(data).encode())
        with pytest.raises(RemoteError, match="is not valid"):
            store.fetch("2026-12-20T020000Z", tmp_path / "back")


# ----------------------------------------------------------------------------- real servers


def major() -> int:
    return int(find_bin().parts[-2])


def needs_17() -> None:
    if major() < incremental.OLDEST:
        pytest.skip("incremental backups need PostgreSQL 17")


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    if os.geteuid() == 0:
        pytest.skip("PostgreSQL does not run as root")
    root = tmp_path_factory.mktemp("incremental")
    settings = ["summarize_wal=on"] if major() >= incremental.OLDEST else []
    server = Cluster(root, "live", *settings, initdb=("--data-checksums", "--wal-segsize=1"))
    (root / "fast=disk").mkdir()
    with server.connect() as conn:
        conn.execute(f"create tablespace fast location '{root / 'fast=disk'}'")
        conn.execute("create database app")
    yield server
    server.stop()


def live_config(folder, server, **physical):
    physical = {
        "checkpoint": "fast",
        "compress": 1,
        "every": "1h",
        "full_every": "1w",
        **physical,
    }
    return make_config(folder, server, server, ("app",), physical=physical)


def take(cfg, parent: Run | None = None) -> Run:
    run = run_physical_backup(cfg)
    assert run.ok, run.data["errors"]
    assert verify_run(run)["ok"], run.data["verify"]
    assert run.parent_id == (parent.run_id if parent else None), run.data.get("full_because")
    return run


def content(conn) -> dict:
    """Every row of every table in the database."""
    tables = conn.execute(
        "select relname, coalesce(spcname, 'pg_default') from pg_class"
        " left join pg_tablespace s on s.oid = reltablespace"
        " where relnamespace = 'public'::regnamespace and relkind = 'r' order by 1"
    ).fetchall()
    return {
        (name, space): conn.execute(
            f"select count(*), md5(string_agg(t::text, '|' order by t::text)) from {name} t"
        ).fetchone()
        for name, space in tables
    }


CHANGES = [
    ["insert into big select g, repeat('n', 90) from generate_series(1, 500) g"],
    [
        "update big set pad = 'changed' where id between 100 and 140",
        "drop table gone",
        "truncate short",
        "insert into short values (5)",
        "create table late tablespace fast as select g id from generate_series(1, 300) g",
        "create index on big (id)",
    ],
    ["delete from big where id > 7000", "vacuum full big", "alter table fresh set tablespace fast"],
    [],  # nothing at all
]


@pytest.fixture
def app(server):
    with server.connect("app") as conn:
        conn.execute(
            "create table big as select g id, repeat('x', 90) pad from generate_series(1, 20000) g"
        )
        conn.execute("create table gone as select g id from generate_series(1, 900) g")
        conn.execute("create table short as select g id from generate_series(1, 900) g")
        conn.execute("create table fresh as select g id from generate_series(1, 900) g")
        conn.execute(
            "create table hot tablespace fast as select g id from generate_series(1, 99) g"
        )
        yield conn
        for name, _ in content(conn):
            conn.execute(f"drop table {name}")


@integration
def test_a_chain_gives_back_every_state(tmp_path, source, server, app):
    needs_17()
    cfg = live_config(tmp_path, server)
    path = write_config(tmp_path, cfg)
    states = []
    run = take(cfg)
    states.append((run, content(app)))
    full = run
    for statements in CHANGES:
        for statement in statements:
            app.execute(statement)
        run = take(cfg, run)
        states.append((run, content(app)))
        assert run.size_bytes < full.size_bytes / 2

    result = run_physical_test(cfg, run)
    assert result["ok"], result
    checks = checks_of(result, "whole cluster")
    assert "put together from 5 backups" in checks["files"]["detail"]
    assert checks["page checksums"]["detail"] == "every page is good"
    left = {p.name for p in cfg.backup.storage.iterdir() if p.name != "state"}
    assert left == {r.run_id for r, _ in states}

    oid = next(f["name"].split(".")[0] for f in run.files if f["kind"] == "tablespace")
    for run, expected in states[1:]:
        new, space = tmp_path / f"new {run.run_id}", tmp_path / f"space={run.run_id}"
        out = invoke(
            path, "restore-cluster", run.run_id, "-D", new, "--tablespace", f"{oid}={space}"
        )
        assert f"files together from {full.run_id}" in out
        assert not list(tmp_path.glob(".backup-guard-pieces-*"))
        assert new.stat().st_mode & 0o777 == space.stat().st_mode & 0o777 == 0o700
        with started(new) as copy, psycopg_connect(server, copy) as conn:
            assert content(conn) == expected
            where = "select pg_tablespace_location(oid) from pg_tablespace where spcname = 'fast'"
            assert conn.execute(where).fetchone()[0] == str(space)


def psycopg_connect(server, copy):
    import psycopg

    dsn = server.dsn.replace(f"port={server.port}", f"port={copy.port}")
    return psycopg.connect(dsn, dbname="app", autocommit=True)


@integration
def test_restore_needs_the_programs_and_room(tmp_path, source, server, app, monkeypatch):
    needs_17()
    cfg = live_config(tmp_path, server)
    path = write_config(tmp_path, cfg)
    run = take(cfg, take(cfg))
    oid = next(f["name"].split(".")[0] for f in run.files if f["kind"] == "tablespace")
    where = ["-D", tmp_path / "new", "--tablespace", f"{oid}={tmp_path / 'space'}"]
    (tmp_path / "empty").mkdir()
    out = invoke(path, "restore-cluster", *where, "--bin-dir", tmp_path / "empty", code=1)
    assert f"needs pg_combinebackup of PostgreSQL {major()}" in out
    real = shutil.disk_usage
    monkeypatch.setattr(incremental.shutil, "disk_usage", lambda p: real(p)._replace(free=1024**2))
    out = invoke(path, "restore-cluster", *where, code=1)
    assert "putting 2 backups together needs about" in out
    monkeypatch.undo()
    monkeypatch.setenv("SOURCE_PW", PASSWORD)
    pieces = tmp_path / "other" / "place"
    invoke(path, "restore-cluster", *where, "--work-dir", pieces)
    assert pieces.is_dir() and not list(pieces.iterdir())


def wait_for_summaries(conn) -> None:
    deadline = time.monotonic() + 30
    until = "select max(end_lsn) >= redo_lsn from pg_available_wal_summaries(), "
    until += "pg_control_checkpoint() group by redo_lsn"
    while not (conn.execute(until).fetchone() or [False])[0]:
        assert time.monotonic() < deadline
        time.sleep(0.1)


@integration
def test_a_server_that_cannot_say_what_changed(tmp_path, source, server, app):
    needs_17()
    cfg = live_config(tmp_path, server)
    path = write_config(tmp_path, cfg)
    first = take(cfg)
    app.execute("insert into short values (1)")
    app.execute("checkpoint")
    wait_for_summaries(app)
    for summary in (server.data / "pg_wal" / "summaries").iterdir():
        summary.unlink()
    event = do_backup(cfg, "physical")
    assert event.ok, event.details
    run = list_runs(cfg.backup.storage)[-1]
    assert run.parent_id is None and run.run_id != first.run_id
    assert "a full one: WAL summaries are required" in " ".join(event.details)
    # And from there on, it goes on as before.
    second = take(cfg, run)
    assert "keeps track of what changes" in invoke(path, "doctor", code=1)

    app.execute("alter system set summarize_wal = off")
    app.execute("select pg_reload_conf()")
    try:
        time.sleep(0.5)
        third = take(cfg)
        assert third.data["full_because"] == "summarize_wal is off on the server"
        assert "ALTER SYSTEM SET summarize_wal = on" in invoke(path, "doctor", code=1)
    finally:
        app.execute("alter system reset summarize_wal")
        app.execute("select pg_reload_conf()")
    assert second


@integration
def test_an_older_server_gets_full_ones(tmp_path, source, server, app):
    if major() >= incremental.OLDEST:
        pytest.skip("this one can make incremental backups")
    cfg = live_config(tmp_path, server)
    take(cfg)
    run = take(cfg)
    said = f"PostgreSQL {major()} has no incremental backups"
    assert said in run.data["full_because"]
    out = invoke(write_config(tmp_path, cfg), "doctor", code=1)
    assert f"✓ {said}" in out or said in out


@integration
def test_damage_in_the_beginning(tmp_path, source, server, app):
    needs_17()
    cfg = live_config(tmp_path, server)
    first = take(cfg)
    second = take(cfg, first)
    base = next(first.path / f["name"] for f in first.files if f["kind"] == "base")
    body = bytearray(base.read_bytes())
    body[len(body) // 2] ^= 0xFF
    base.write_bytes(body)
    # Nobody has noticed yet: the test of the second one does.
    event = do_restore_test(cfg, second.run_id, "physical")
    assert not event.ok
    third = run_physical_backup(cfg)
    assert third.parent_id is None and "the restore test of" in third.data["full_because"]
    assert not verify_run(Run.load(first.path))["ok"]
    assert [is_good(r) for r in list_runs(cfg.backup.storage)] == [False, False, True]


@integration
def test_a_backup_user_with_few_rights(tmp_path, source, server, app):
    needs_17()
    with server.connect() as conn:
        conn.execute(f"create role saver login replication password '{PASSWORD}'")
    try:
        cfg = live_config(tmp_path, server, wal=None)
        cfg.source.user = "saver"
        run = take(cfg, take(cfg))
        assert run_physical_test(cfg, run)["ok"]
    finally:
        with server.connect() as conn:
            conn.execute("drop role saver")


@integration
def test_recovery_goes_on_from_an_incremental_one(tmp_path, source, server, app):
    needs_17()
    cfg = live_config(tmp_path, server, wal={"slot": "incremental"})
    path = write_config(tmp_path, cfg)
    try:
        with receiver(cfg):
            arrived(cfg, server)
            first = take(cfg)
            app.execute("update big set pad = 'one' where id < 50")
            second = take(cfg, first)
            app.execute("update big set pad = 'two' where id < 90")
            result = run_recovery_test(cfg, second)
            assert result["ok"], result
            expected = content(app)
            lsn = app.execute("select pg_current_wal_insert_lsn()::text").fetchone()[0]
            app.execute("delete from big")
            arrived(cfg, server)
        oid = next(f["name"].split(".")[0] for f in second.files if f["kind"] == "tablespace")
        new = tmp_path / "new"
        invoke(
            *(path, "restore-cluster", "-D", new, "--to-lsn", lsn),
            *("--tablespace", f"{oid}={tmp_path / 'space'}"),
        )
        with started(new) as copy:
            ask(server, copy, "select 1")  # until recovery is over
            with psycopg_connect(server, copy) as conn:
                assert content(conn) == expected
    finally:
        with server.connect() as conn:
            conn.execute("select pg_drop_replication_slot('incremental')")


@integration
@needs_s3
def test_only_the_offsite_chain_is_left(tmp_path, source, server, app, remote, keys):
    needs_17()
    bucket_config(tmp_path / "unused", remote)  # makes the bucket
    remote["encryption"] = {"recipients": [keys[0]], "identity_file": str(keys[1])}
    cfg = live_config(tmp_path, server)
    data = cfg.model_dump(mode="json", exclude_none=True)
    cfg = Config.model_validate({**data, "remote": remote})
    path = write_config(tmp_path, cfg)
    run = take(cfg)
    for number in (1, 2):
        app.execute(f"insert into short values ({number})")
        run = take(cfg, run)
    expected = content(app)
    assert do_push(cfg)[0].ok
    event = do_remote_test(cfg, "physical")
    assert event.ok, event.details
    shutil.rmtree(cfg.backup.storage)
    out = invoke(path, "fetch", "--type", "physical", "-o", tmp_path / "back")
    assert "what it builds on is there as well" in out
    oid = next(f["name"].split(".")[0] for f in run.files if f["kind"] == "tablespace")
    new = tmp_path / "new"
    invoke(
        *(tmp_path / "no-config.yml", "restore-cluster", "--from", tmp_path / "back" / run.run_id),
        *("-D", new, "--tablespace", f"{oid}={tmp_path / 'space'}"),
    )
    with started(new) as copy, psycopg_connect(server, copy) as conn:
        assert content(conn) == expected


@pytest.fixture
def standby(tmp_path, server):
    """A replica of the server, on a port of its own."""
    needs_17()
    copy = object.__new__(Cluster)
    copy.bin, copy.data, copy.log = find_bin(), tmp_path / "standby", tmp_path / "standby.log"
    copy.port = free_port()
    copy._run(
        *("pg_basebackup", "-d", server.dsn, "-D", str(copy.data), "-R", "--checkpoint=fast"),
        *(
            "-T",
            f"{server.root.parent / 'fast=disk'}={tmp_path / 'its disk'}".replace("=d", "\\=d"),
        ),
    )
    with (copy.data / "postgresql.conf").open("a") as conf:
        conf.write(f"port={copy.port}\n")
    copy.start()
    yield copy
    copy.stop()


@integration
def test_a_replica_that_becomes_the_server(tmp_path, source, server, app, standby):
    cfg = live_config(tmp_path, standby)

    def settle(number: int) -> None:
        """Something to copy, a checkpoint after it, and the replica has seen both."""
        app.execute(f"insert into short values ({number})")
        app.execute("checkpoint")
        lsn = app.execute("select pg_current_wal_lsn()::text").fetchone()[0]
        with standby.connect() as conn:
            deadline = time.monotonic() + 30
            while not conn.execute(f"select pg_last_wal_replay_lsn() >= '{lsn}'").fetchone()[0]:
                assert time.monotonic() < deadline
                time.sleep(0.1)

    settle(1)
    first = take(cfg)
    settle(2)
    second = take(cfg, first)
    assert run_physical_test(cfg, second)["ok"]
    # So little has happened that the server refuses, and a full one is made.
    event = do_backup(cfg, "physical")
    assert event.ok, event.details

    with standby.connect("app") as conn:
        conn.execute("select pg_promote()")
        conn.execute("insert into short values (3)")
        expected = content(conn)
        third = run_physical_backup(cfg)
        assert third.ok, third.data["errors"]
        assert third.parent_id, third.data["full_because"]
        assert run_physical_test(cfg, third)["ok"]
        assert content(conn) == expected


@integration
def test_a_whole_life(tmp_path, source, server, app, monkeypatch):
    """Weeks go by: chains begin and end, and at any time every backup that is left works."""
    needs_17()
    retention = {"keep_last": 2, "daily": 0, "weekly": 0, "monthly": 0}
    cfg = live_config(tmp_path, server, full_every="2h", retention=retention)
    parents = []
    for number in range(5):
        app.execute(f"insert into short values ({number})")
        assert do_backup(cfg, "physical").ok
        run = list_runs(cfg.backup.storage)[-1]
        parents.append(run.parent_id)
        # Everything is an hour older the next time.
        for old in list_runs(cfg.backup.storage):
            began = datetime.fromisoformat(old.data["started_at"]) - timedelta(hours=1)
            old.data["started_at"] = began.isoformat()
            old.save()
        do_prune(cfg)
        runs = list_runs(cfg.backup.storage)
        assert not [r.broken for r in runs if r.broken]
    assert [bool(p) for p in parents] == [False, True, False, True, False]
    result = do_restore_test(cfg, kind="physical")
    assert result.ok, result.details
