from __future__ import annotations

import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pytest

from backup_guard import secrets
from backup_guard.manifest import RUN_ID_FORMAT, Run

from . import clusters, mysql_servers, oracle_servers

CONTENT = b"0123456789"


def make_run(
    storage: Path,
    when: datetime,
    status: str = "ok",
    verify_ok: bool | None = True,
    source: str = "postgres@localhost:5432/postgres",
    kind: str = "logical",
    restore_ok: bool | None = None,
    databases: tuple[str, ...] = ("app",),
) -> Run:
    """Write a fake run folder with a manifest, for tests that don't need PostgreSQL."""
    run_id = when.astimezone(timezone.utc).strftime(RUN_ID_FORMAT)
    path = storage / run_id
    path.mkdir(parents=True)
    (path / "app.dump").write_bytes(CONTENT)
    data = {
        "run_id": run_id,
        "type": kind,
        "source": source,
        "started_at": when.isoformat(),
        "finished_at": when.isoformat(),
        "status": status,
        "databases": list(databases),
        "files": [
            {
                "name": "app.dump",
                "kind": "dump",
                "database": "app",
                "size": len(CONTENT),
                "sha256": hashlib.sha256(CONTENT).hexdigest(),
            }
        ],
        "errors": [] if status == "ok" else ["app: boom"],
    }
    if verify_ok is not None:
        data["verify"] = {
            "ok": verify_ok,
            "checked_at": when.isoformat(),
            "problems": [] if verify_ok else ["checksum"],
        }
    if restore_ok is not None:
        data["restore_test"] = {
            "run_id": run_id,
            "ok": restore_ok,
            "finished_at": when.isoformat(),
            "duration_s": 3,
            "databases": [],
        }
    (path / "manifest.json").write_text(json.dumps(data))
    return Run.load(path)


@pytest.fixture
def storage(tmp_path: Path) -> Path:
    path = tmp_path / "backups"
    path.mkdir(mode=0o700)
    return path


@pytest.fixture(autouse=True)
def _forget_secrets():
    secrets.reset()
    yield
    secrets.reset()


# --- real PostgreSQL servers -------------------------------------------------------------------


def pytest_collection_modifyitems(items):
    for marker, reason in (
        ("integration", clusters.why_not()),
        ("mysql", mysql_servers.why_not()),
        ("oracle", oracle_servers.why_not()),
    ):
        for item in items:
            if reason and marker in item.keywords:
                item.add_marker(pytest.mark.skip(reason=reason))


@pytest.fixture(scope="session")
def _servers(tmp_path_factory):
    root = tmp_path_factory.mktemp("servers")
    servers = {
        "source": clusters.Cluster(root, "source", initdb=("--data-checksums",)),
        "scratch": clusters.Cluster(root, "scratch"),
    }
    yield servers
    for server in servers.values():
        server.stop()


@pytest.fixture
def source(_servers, monkeypatch):
    monkeypatch.setenv("SOURCE_PW", clusters.PASSWORD)
    monkeypatch.setenv("PATH", f"{clusters.find_bin()}:{os.environ['PATH']}")
    return _servers["source"]


@pytest.fixture
def scratch(_servers):
    return _servers["scratch"]


@pytest.fixture
def shop(source):
    """A small database with generated data."""
    with source.connect() as conn:
        conn.execute("drop database if exists shop with (force)")
        conn.execute("create database shop")
    with source.connect("shop") as conn:
        conn.execute(
            """
            create schema sales;
            create table sales."Order Lines" (id serial primary key, qty int not null);
            insert into sales."Order Lines" (qty) select g % 7 + 1 from generate_series(1, 2500) g;
            create table public.notes (id int primary key, body text);
            insert into public.notes select g, 'note ' || g from generate_series(1, 40) g;
            create index notes_body on public.notes (body);
            create view public.long_notes as select * from public.notes where length(body) > 6;
            create function public.twice(int) returns int language sql as 'select $1 * 2';
            analyze;
            """
        )
    yield "shop"
    with source.connect() as conn:
        conn.execute("drop database if exists shop with (force)")
