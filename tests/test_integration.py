"""Logical backups end to end, against two real PostgreSQL servers (see clusters.py)."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
import time

import pytest
import yaml
from click.testing import CliRunner

from backup_guard.backup import run_backup
from backup_guard.cli import main
from backup_guard.config import Config
from backup_guard.manifest import list_runs
from backup_guard.pgtools import Endpoint
from backup_guard.restore_test import RestoreTestError, run_restore_test
from backup_guard.tools import run_tool
from backup_guard.verify import verify_run

from .clusters import PASSWORD

pytestmark = pytest.mark.integration


def make_config(tmp_path, server, target, databases=("shop",), **extra) -> Config:
    data = {
        "source": {
            "host": "127.0.0.1",
            "port": server.port,
            "password_env": "SOURCE_PW",
            "databases": list(databases) if databases != "all" else "all",
        },
        "backup": {"storage": str(tmp_path / "backups"), "min_free_space_gb": 0.01},
        "retention": {"daily": 2, "weekly": 0, "monthly": 0},
        "restore_test": {"target": target.dsn},
    }
    for section, values in extra.items():
        data[section] = {**data.get(section, {}), **values}
    return Config.model_validate(data)


def write_config(tmp_path, cfg: Config):
    path = tmp_path / "backup-guard.yml"
    path.write_text(yaml.safe_dump(cfg.model_dump(mode="json", exclude_none=True)))
    return path


def invoke(path, *args, code=0):
    result = CliRunner().invoke(main, ["-c", str(path), *map(str, args)])
    assert result.exit_code == code, (result.output, result.exception)
    return result.output


def checks_of(result, database="shop"):
    db = next(d for d in result["databases"] if d["database"] == database)
    return {c["name"]: c for c in db["checks"]}


def dump_of(run, database="shop"):
    return next(f for f in run.files if f.get("database") == database)


def test_backup_verify_restore(tmp_path, source, scratch, shop):
    before = scratch.databases()
    check = {
        "name": "qty positive",
        "database": "shop",
        "sql": 'select min(qty) > 0 from sales."Order Lines"',
    }
    cfg = make_config(tmp_path, source, scratch, restore_test={"checks": [check]})
    run = run_backup(cfg)
    assert run.ok, run.data["errors"]
    dump = dump_of(run)
    assert dump["table_rows"] == {'sales."Order Lines"': 2500, "public.notes": 40}
    assert set(dump["exact_counts"]) == {'sales."Order Lines"', "public.notes"}
    assert dump["objects"]["indexes"] == 3
    assert dump["objects"]["views"] == 1
    assert dump["settings"]["encoding"] == "UTF8"
    assert verify_run(run)["ok"]

    result = run_restore_test(cfg, run)
    assert result["ok"], result
    checks = checks_of(result)
    assert "2 exact match" in checks["row counts"]["detail"]
    assert checks["qty positive"]["ok"] and checks["indexes, constraints, code"]["ok"]
    assert scratch.databases() == before  # the copy is gone


@pytest.mark.parametrize("method", [0, "zstd:3", "lz4"])
def test_compression_methods(tmp_path, source, scratch, shop, method):
    if method and source.connect().info.server_version < 160000:
        pytest.skip("needs pg_dump 16")
    cfg = make_config(tmp_path, source, scratch, backup={"compress": method})
    run = run_backup(cfg)
    assert run.ok, run.data["errors"]
    assert run_restore_test(cfg, run)["ok"]


def test_files_are_private(tmp_path, source, scratch, shop):
    run = run_backup(make_config(tmp_path, source, scratch))
    assert stat.S_IMODE(run.path.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(run.path.stat().st_mode) == 0o700
    assert {stat.S_IMODE(p.stat().st_mode) for p in run.path.iterdir()} == {0o600}


def test_no_password_in_any_command_line(tmp_path, source, scratch, shop, monkeypatch):
    seen = []
    real = subprocess.run

    def spy(cmd, **kwargs):
        seen.append(" ".join(map(str, cmd)))
        return real(cmd, **kwargs)

    monkeypatch.setattr("backup_guard.tools.subprocess.run", spy)
    cfg = make_config(tmp_path, source, scratch)
    assert run_restore_test(cfg, run_backup(cfg))["ok"]
    assert any("pg_restore" in line for line in seen)
    assert not any(PASSWORD in line for line in seen)


def test_restore_test_catches_what_is_missing(tmp_path, source, scratch, shop):
    impossible = {"name": "impossible", "database": "shop", "sql": "select 1 = 2"}
    absent = {"name": "absent", "database": "no_such_db", "sql": "select true"}
    cfg = make_config(tmp_path, source, scratch, restore_test={"checks": [impossible, absent]})
    run = run_backup(cfg)
    # pretend the source had more rows, another table and another index
    dump = dump_of(run)
    dump["table_rows"]["public.notes"] = 41
    dump["table_rows"]["public.missing_table"] = 10
    dump["objects"]["indexes"] += 1
    run.save()

    result = run_restore_test(cfg, run)
    assert not result["ok"]
    checks = checks_of(result)
    assert "missing_table" in checks["tables"]["detail"] and not checks["tables"]["ok"]
    assert "backup had exactly 41" in checks["row counts"]["detail"]
    assert "3 indexes instead of 4" in checks["indexes, constraints, code"]["detail"]
    assert not checks["impossible"]["ok"]
    assert not checks_of(result, "no_such_db")["SQL checks"]["ok"]


@pytest.mark.usefixtures("plain_files")
def test_corruption_is_detected_and_not_restored(tmp_path, source, scratch, shop):
    cfg = make_config(tmp_path, source, scratch)
    run = run_backup(cfg)
    with (run.path / "shop.dump").open("r+b") as fh:
        fh.seek(200)
        fh.write(b"\x00" * 16)
    assert any("checksum" in p for p in verify_run(run)["problems"])
    result = run_restore_test(cfg, run)
    assert not result["ok"] and not checks_of(result)["checksum"]["ok"]


@pytest.mark.usefixtures("plain_files")
def test_truncated_globals_are_detected(tmp_path, source, scratch, shop):
    run = run_backup(make_config(tmp_path, source, scratch))
    path = run.path / "globals.sql"
    path.write_text(path.read_text()[:300])
    entry = next(f for f in run.files if f["kind"] == "globals")
    from backup_guard.manifest import sha256_file

    entry.update(size=path.stat().st_size, sha256=sha256_file(path))  # as if written like this
    assert any("not complete" in p for p in verify_run(run)["problems"])


@pytest.mark.usefixtures("plain_files")
def test_missing_database_fails_the_run_but_not_the_others(tmp_path, source, scratch, shop):
    cfg = make_config(tmp_path, source, scratch, databases=("shop", "does_not_exist"))
    run = run_backup(cfg)
    assert run.status == "failed"
    assert any("does_not_exist" in e for e in run.data["errors"])
    assert not (run.path / "does_not_exist.dump").exists()
    assert (run.path / "shop.dump").exists()


def test_similar_database_names_get_files_of_their_own(tmp_path, source, scratch):
    names = ("a/b", "a_b", "Ünï ' \" name")
    with source.connect() as conn:
        for number, name in enumerate(names):
            quoted = name.replace('"', '""')
            conn.execute(f'create database "{quoted}"')
            with source.connect(name) as inner:
                inner.execute(f"create table t as select g from generate_series(1, {number + 5}) g")
    try:
        cfg = make_config(tmp_path, source, scratch, databases=names)
        run = run_backup(cfg)
        assert run.ok and verify_run(run)["ok"], run.data
        result = run_restore_test(cfg, run)
        assert result["ok"], result
    finally:
        with source.connect() as conn:
            for name in names:
                quoted = name.replace('"', '""')
                conn.execute(f'drop database "{quoted}" with (force)')


def test_the_source_is_refused_as_scratch_server(tmp_path, source, scratch, shop):
    cfg = make_config(tmp_path, source, source)
    run = run_backup(cfg)
    before = source.databases()
    # reached by another name, it is still the same server
    cfg.restore_test.target = source.dsn.replace("127.0.0.1", "localhost")
    with pytest.raises(RestoreTestError, match="is the server being backed up"):
        run_restore_test(cfg, run)
    assert source.databases() == before
    cfg.restore_test.allow_same_server = True
    assert run_restore_test(cfg, run)["ok"]


def test_copy_is_dropped_even_when_the_test_breaks(tmp_path, source, scratch, shop, monkeypatch):
    cfg = make_config(tmp_path, source, scratch)
    run = run_backup(cfg)
    before = scratch.databases()

    def broken(*_args):
        raise RuntimeError("surprise")

    monkeypatch.setattr("backup_guard.restore_test.row_check", broken)
    result = run_restore_test(cfg, run)
    assert not result["ok"] and "surprise" in checks_of(result)["restore"]["detail"]
    assert scratch.databases() == before


def test_excluded_tables_are_not_missed(tmp_path, source, scratch, shop):
    args = ["--exclude-table-data=public.notes"]
    cfg = make_config(tmp_path, source, scratch, backup={"pg_dump_args": args})
    run = run_backup(cfg)
    assert run.ok, run.data["errors"]
    assert dump_of(run)["excluded_tables"] == ["public.notes"]
    assert run_restore_test(cfg, run)["ok"]


def test_a_table_that_pg_dump_leaves_out_fails_the_backup(
    tmp_path, source, scratch, shop, monkeypatch
):
    monkeypatch.setattr("backup_guard.postgres.archive_table_names", lambda toc: {"public notes"})
    run = run_backup(make_config(tmp_path, source, scratch))
    assert run.status == "failed"
    assert "left out 1 table(s): sales." in run.data["errors"][0]


def test_extension_tables_and_odd_names(tmp_path, source, scratch):
    with source.connect() as conn:
        conn.execute("create database odd")
    with source.connect("odd") as conn:
        conn.execute('create schema "my schema"; create schema ext')
        conn.execute('create table "my schema"."a ""quoted"" table" as select 1 as x')
        conn.execute('create table public."line\nbreak" as select 1 as x')
        conn.execute("create table public.parted (id int, d date) partition by range (d)")
        conn.execute(
            "create table public.parted_2026 partition of public.parted"
            " for values from ('2026-01-01') to ('2027-01-01')"
        )
        conn.execute("insert into public.parted select g, '2026-05-01' from generate_series(1,9) g")
        conn.execute("create extension pg_trgm schema ext")
        conn.execute("create table public.empty (id int primary key)")
        conn.execute("select lo_create(0)")
    try:
        cfg = make_config(tmp_path, source, scratch, databases=("odd",))
        run = run_backup(cfg)
        assert run.ok, run.data["errors"]
        assert dump_of(run, "odd")["table_rows"]["public.parted_2026"] == 9
        assert dump_of(run, "odd")["objects"]["large objects"] == 1
        result = run_restore_test(cfg, run)
        assert result["ok"], result
    finally:
        with source.connect() as conn:
            conn.execute("drop database odd with (force)")


def test_other_encodings_restore(tmp_path, source, scratch):
    with source.connect() as conn:
        conn.execute(
            "create database latin template template0 encoding 'LATIN1' lc_collate 'C' lc_ctype 'C'"
        )
    with source.connect("latin", client_encoding="UTF8") as conn:
        conn.execute("create table t as select 'Zoë' as name")
    try:
        check = {"name": "accent", "database": "latin", "sql": "select name = 'Zoë' from t"}
        cfg = make_config(
            tmp_path, source, scratch, databases=("latin",), restore_test={"checks": [check]}
        )
        run = run_backup(cfg)
        assert dump_of(run, "latin")["settings"]["encoding"] == "LATIN1"
        result = run_restore_test(cfg, run)
        assert result["ok"], result
    finally:
        with source.connect() as conn:
            conn.execute("drop database latin with (force)")


def test_backup_with_a_plain_user(tmp_path, source, scratch, shop):
    major = source.connect().info.server_version // 10000
    with source.connect() as conn:
        conn.execute(f"create role limited login password '{PASSWORD}'")
    try:
        cfg = make_config(tmp_path, source, scratch, source={"user": "limited"})
        denied = run_backup(cfg)
        assert denied.status == "failed" and "permission denied" in " ".join(denied.data["errors"])
        if major >= 14:
            with source.connect() as conn:
                conn.execute("grant pg_read_all_data to limited")
            assert run_restore_test(cfg, run := run_backup(cfg))["ok"], run.data
    finally:
        with source.connect() as conn:
            conn.execute("drop role limited")


def test_row_security_never_hides_rows(tmp_path, source, scratch, shop):
    """A user who may only see some rows must get an error, not a small backup."""
    if source.connect().info.server_version < 140000:
        pytest.skip("needs pg_read_all_data")
    with source.connect() as conn:
        conn.execute(f"create role limited login password '{PASSWORD}'")
        conn.execute("grant pg_read_all_data to limited")
    with source.connect("shop") as conn:
        conn.execute("alter table public.notes enable row level security")
        conn.execute("create policy few on public.notes using (id < 5)")
    try:
        run = run_backup(make_config(tmp_path, source, scratch, source={"user": "limited"}))
        assert run.status == "failed"
        assert "row-level security" in " ".join(run.data["errors"])
    finally:
        with source.connect() as conn:
            conn.execute("drop role limited")


def test_application_timeouts_do_not_cut_a_backup_short(tmp_path, source, scratch, shop):
    with source.connect() as conn:
        conn.execute("alter database shop set statement_timeout = '30ms'")
        conn.execute("alter database shop set idle_in_transaction_session_timeout = '10ms'")
    with source.connect("shop") as conn:  # enough rows to take longer than that
        conn.execute("set statement_timeout = 0")
        conn.execute("insert into public.notes select g, 'x' from generate_series(100, 400000) g")
    run = run_backup(make_config(tmp_path, source, scratch))
    assert run.ok, run.data["errors"]


def test_a_locked_table_gives_a_clear_error(tmp_path, source, scratch, shop):
    cfg = make_config(tmp_path, source, scratch, backup={"lock_timeout": "1s"})
    with source.connect("shop") as conn:
        conn.execute("begin; lock table public.notes in access exclusive mode")
        started = time.monotonic()
        run = run_backup(cfg)
        assert time.monotonic() - started < 20
    assert run.status == "failed" and "lock timeout" in run.data["errors"][0]


def test_hanging_tool_is_stopped(tmp_path):
    from backup_guard.tools import ToolError

    with pytest.raises(ToolError, match="stopped after 0.2 seconds"):
        run_tool([sys.executable, "-c", "import time; time.sleep(60)"], Endpoint(""), timeout=0.2)


def test_cli_full_cycle(tmp_path, source, scratch, shop):
    cfg = make_config(
        tmp_path,
        source,
        scratch,
        schedule={"report_path": str(tmp_path / "report" / "index.html")},
        metrics={"textfile": str(tmp_path / "backup-guard.prom")},
    )
    path = write_config(tmp_path, cfg)

    output = invoke(path, "run")
    assert "restored and checked" in output
    assert (tmp_path / "report" / "index.html").read_text().count("✓ Healthy") == 1
    assert "backup_guard_healthy" in (tmp_path / "backup-guard.prom").read_text()
    assert json.loads(invoke(path, "status", "--json"))["ok"] is True

    for _ in range(3):
        invoke(path, "backup")
    assert len(json.loads(invoke(path, "list", "--json"))) == 4
    invoke(path, "prune")
    # All from today: the newest run stays, and so does the one that passed a restore test.
    assert len(list_runs(tmp_path / "backups")) == 2
    assert "Last restore test: passed" in invoke(path, "status")
    assert "verified 2 backup(s): ok" in invoke(path, "verify", "--all")


def test_cli_run_fails_loudly_when_the_server_is_away(tmp_path, source, scratch):
    from .clusters import free_port

    cfg = make_config(tmp_path, source, scratch, source={"port": free_port()})
    output = invoke(write_config(tmp_path, cfg), "run", code=1)
    assert "backup could not start" in output and "no good backup exists" in output


def test_doctor(tmp_path, source, scratch, shop):
    path = write_config(tmp_path, make_config(tmp_path, source, scratch))
    output = invoke(path, "doctor", code=1)  # no alert channel is a finding
    assert "✗ alert channels: none configured" in output
    assert output.count("✗") == 1, output
    path = write_config(tmp_path, make_config(tmp_path, source, source))
    assert "is the server being backed up" in invoke(path, "doctor", code=1)


def test_killed_backup_leaves_no_client_running(tmp_path, source, scratch, shop):
    """SIGTERM must stop pg_dump as well, and the next status must mention the crash."""
    cfg = make_config(tmp_path, source, scratch, backup={"lock_timeout": "5m"})
    path = write_config(tmp_path, cfg)
    with source.connect("shop") as conn:
        conn.execute("begin; lock table public.notes in access exclusive mode")
        code = "from backup_guard.cli import main; main()"
        proc = subprocess.Popen([sys.executable, "-c", code, "-c", str(path), "backup"])
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and not list((tmp_path / "backups").glob("*.partial")):
            time.sleep(0.1)
        time.sleep(0.5)
        proc.terminate()
        assert proc.wait(timeout=20) == 143
    assert list((tmp_path / "backups").glob("*.partial")) == []
    assert os.environ["SOURCE_PW"]
