"""End-to-end tests against a real PostgreSQL server.

Set PGGUARD_TEST_DSN to a superuser connection string, for example:

    PGGUARD_TEST_DSN="host=127.0.0.1 port=5432 user=postgres password=postgres" pytest

The tests create and drop their own databases (prefixed pgguard_it_).
"""

from __future__ import annotations

import os
import uuid

import psycopg
import pytest
from click.testing import CliRunner
from psycopg import sql

from pgguard.backup import run_backup
from pgguard.cli import main
from pgguard.config import Config
from pgguard.manifest import list_runs
from pgguard.restore_test import run_restore_test
from pgguard.verify import verify_run

DSN = os.environ.get("PGGUARD_TEST_DSN")
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not DSN, reason="PGGUARD_TEST_DSN not set"),
]


def _admin():
    return psycopg.connect(DSN, dbname="postgres", autocommit=True)


@pytest.fixture
def source_db():
    name = f"pgguard_it_{uuid.uuid4().hex[:8]}"
    with _admin() as conn:
        conn.execute(sql.SQL("create database {}").format(sql.Identifier(name)))
    with psycopg.connect(DSN, dbname=name, autocommit=True) as conn:
        conn.execute(
            """
            create schema sales;
            create table sales."Order Lines" (id serial primary key, qty int not null);
            insert into sales."Order Lines" (qty) select g % 7 + 1 from generate_series(1, 2500) g;
            create table public.notes (id int primary key, body text);
            insert into public.notes select g, 'note ' || g from generate_series(1, 40) g;
            analyze;
            """
        )
    yield name
    with _admin() as conn:
        conn.execute(
            sql.SQL("drop database if exists {} with (force)").format(sql.Identifier(name))
        )


def _config(tmp_path, db, checks=None):
    info = psycopg.conninfo.conninfo_to_dict(DSN)
    return Config.model_validate(
        {
            "source": {
                "host": info.get("host", "localhost"),
                "port": int(info.get("port", 5432)),
                "user": info.get("user", "postgres"),
                "databases": [db],
            },
            "backup": {"storage": str(tmp_path / "backups"), "min_free_space_gb": 0.01},
            "retention": {"daily": 2, "weekly": 0, "monthly": 0},
            "restore_test": {
                "target": psycopg.conninfo.make_conninfo(DSN, dbname="postgres"),
                "checks": checks or [],
            },
        }
    )


@pytest.fixture(autouse=True)
def _password_env(monkeypatch):
    info = psycopg.conninfo.conninfo_to_dict(DSN or "")
    if info.get("password"):
        monkeypatch.setenv("PGPASSWORD", info["password"])


def test_backup_verify_restore(tmp_path, source_db):
    cfg = _config(
        tmp_path,
        source_db,
        checks=[
            {
                "name": "qty positive",
                "database": source_db,
                "sql": 'select min(qty) > 0 from sales."Order Lines"',
            }
        ],
    )
    run = run_backup(cfg)
    assert run.ok, run.data["errors"]
    dump = next(f for f in run.files if f["kind"] == "dump")
    assert dump["table_rows"]['sales."Order Lines"'] == 2500
    assert dump["table_rows"]["public.notes"] == 40
    assert set(dump["exact_counts"]) == {'sales."Order Lines"', "public.notes"}

    assert verify_run(run)["ok"]
    result = run_restore_test(cfg, run)
    assert result["ok"], result
    checks = {c["name"]: c for c in result["databases"][0]["checks"]}
    assert checks["row counts"]["ok"] and "2 exact match" in checks["row counts"]["detail"]
    assert checks["qty positive"]["ok"]

    # scratch database was dropped
    with _admin() as conn:
        left = conn.execute("select count(*) from pg_database where datname like 'pgguard_rt_%'")
        assert left.fetchone()[0] == 0


def test_restore_test_catches_bad_data(tmp_path, source_db):
    cfg = _config(
        tmp_path,
        source_db,
        checks=[{"name": "impossible", "database": source_db, "sql": "select 1 = 2"}],
    )
    run = run_backup(cfg)
    # pretend the backup should have held more rows and another table
    dump = next(f for f in run.files if f["kind"] == "dump")
    dump["table_rows"]["public.notes"] = 41
    dump["table_rows"]["public.missing_table"] = 10
    run.save()

    result = run_restore_test(cfg, run)
    assert not result["ok"]
    checks = {c["name"]: c for c in result["databases"][0]["checks"]}
    assert not checks["tables"]["ok"] and "missing_table" in checks["tables"]["detail"]
    assert (
        not checks["row counts"]["ok"] and "backup had exactly 41" in checks["row counts"]["detail"]
    )
    assert not checks["impossible"]["ok"]


def test_corruption_is_detected(tmp_path, source_db):
    cfg = _config(tmp_path, source_db)
    run = run_backup(cfg)
    dump = next(f for f in run.files if f["kind"] == "dump")
    with (run.path / dump["name"]).open("r+b") as fh:
        fh.seek(200)
        fh.write(b"\x00" * 16)
    result = verify_run(run)
    assert not result["ok"]
    assert any("checksum" in p for p in result["problems"])


def test_unreachable_database_fails_the_run(tmp_path, source_db):
    cfg = _config(tmp_path, source_db)
    cfg.source.databases = [source_db, "pgguard_it_does_not_exist"]
    run = run_backup(cfg)
    assert run.status == "failed"
    assert any("does_not_exist" in e for e in run.data["errors"])
    assert not (run.path / "pgguard_it_does_not_exist.dump").exists()


def test_cli_full_cycle(tmp_path, source_db):
    cfg = _config(tmp_path, source_db)
    path = tmp_path / "pgguard.yml"
    import yaml

    data = cfg.model_dump(mode="json", exclude_none=True)
    data["schedule"]["report_path"] = str(tmp_path / "report" / "index.html")
    path.write_text(yaml.safe_dump(data))

    runner = CliRunner()
    result = runner.invoke(main, ["-c", str(path), "run"])
    assert result.exit_code == 0, result.output
    assert "restored and checked" in result.output
    assert (tmp_path / "report" / "index.html").read_text().count("Healthy") == 1

    result = runner.invoke(main, ["-c", str(path), "status", "--json"])
    assert result.exit_code == 0, result.output
    assert '"ok": true' in result.output

    for _ in range(3):
        assert runner.invoke(main, ["-c", str(path), "backup"]).exit_code == 0
    assert len(list_runs(tmp_path / "backups")) == 4
    result = runner.invoke(main, ["-c", str(path), "prune"])
    assert result.exit_code == 0, result.output
    # all from today: the newest run is both 'newest' and 'daily', so one stays
    assert len(list_runs(tmp_path / "backups")) == 1
    # the restore-test history survives pruning of the run it tested
    result = runner.invoke(main, ["-c", str(path), "status"])
    assert "Last restore test: passed" in result.output
