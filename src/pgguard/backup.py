"""Logical backups with pg_dump (custom format) and pg_dumpall --globals-only."""

from __future__ import annotations

import logging
import shutil
import time
from pathlib import Path

from . import __version__
from .config import Config
from .manifest import (
    PARTIAL_SUFFIX,
    SCHEMA_VERSION,
    Run,
    iso,
    new_run_id,
    sha256_file,
    utcnow,
)
from .pgtools import (
    PgToolError,
    count_rows,
    list_databases,
    run_tool,
    server_info,
    source_endpoint,
    table_estimates,
    tool_major_version,
)

log = logging.getLogger(__name__)


class BackupError(Exception):
    """The run could not start (no space, no connection, wrong client version)."""


def _safe_filename(dbname: str) -> str:
    keep = "".join(ch if ch.isalnum() or ch in "-_." else "_" for ch in dbname)
    return keep or "db"


def check_free_space(storage: Path, min_free_gb: float) -> float:
    free_gb = shutil.disk_usage(storage).free / 1024**3
    if free_gb < min_free_gb:
        raise BackupError(
            f"only {free_gb:.1f} GB free in {storage}, need at least {min_free_gb:g} GB"
        )
    return free_gb


def run_backup(cfg: Config) -> Run:
    storage = cfg.backup.storage
    storage.mkdir(parents=True, exist_ok=True)
    check_free_space(storage, cfg.backup.min_free_space_gb)

    source = source_endpoint(cfg.source)
    try:
        server_major, server_version = server_info(source)
    except Exception as exc:
        raise BackupError(f"cannot connect to {source.describe()}: {exc}") from exc
    client_major = tool_major_version("pg_dump")
    if client_major < server_major:
        raise BackupError(
            f"pg_dump {client_major} cannot back up a PostgreSQL {server_major} server; "
            f"use client tools version {server_major} or newer"
        )

    if cfg.source.databases == "all":
        databases = list_databases(source, cfg.source.exclude)
    else:
        databases = list(cfg.source.databases)
    if not databases:
        raise BackupError("no databases to back up")

    started = utcnow()
    run_id = new_run_id(started)
    # Run ids have one-second resolution; wait for a free one if runs come back to back.
    while (storage / run_id).exists() or (storage / f"{run_id}{PARTIAL_SUFFIX}").exists():
        time.sleep(0.2)
        started = utcnow()
        run_id = new_run_id(started)
    partial = storage / f"{run_id}{PARTIAL_SUFFIX}"
    partial.mkdir()
    run = Run(
        path=partial,
        data={
            "schema": SCHEMA_VERSION,
            "tool_version": __version__,
            "run_id": run_id,
            "type": "logical",
            "started_at": iso(started),
            "finished_at": None,
            "status": "running",
            "source": source.describe(),
            "server_version": server_version,
            "client_version": client_major,
            "databases": databases,
            "files": [],
            "errors": [],
        },
    )
    run.save()
    log.info("backup %s: %d database(s) from %s", run_id, len(databases), source.describe())

    if cfg.backup.include_globals:
        _dump_globals(run, source)
    for db in databases:
        _dump_database(run, source, db, cfg)

    run.data["finished_at"] = iso(utcnow())
    run.data["duration_s"] = round((utcnow() - started).total_seconds(), 1)
    run.data["status"] = "ok" if not run.data["errors"] else "failed"
    run.save()

    final = storage / run_id
    partial.rename(final)
    run.path = final
    log.info(
        "backup %s finished: %s, %d file(s), %d error(s)",
        run_id,
        run.data["status"],
        len(run.files),
        len(run.data["errors"]),
    )
    return run


def _record_file(
    run: Run, path: Path, kind: str, database: str | None, seconds: float, **extra
) -> None:
    entry = {
        "name": path.name,
        "kind": kind,
        "database": database,
        "size": path.stat().st_size,
        "sha256": sha256_file(path),
        "duration_s": round(seconds, 1),
    }
    entry.update(extra)
    run.data["files"].append(entry)
    run.save()


def _dump_globals(run: Run, source) -> None:
    out = run.path / "globals.sql"
    t0 = time.monotonic()
    try:
        # --no-role-passwords lets a non-superuser back up roles (PostgreSQL 10+).
        run_tool(
            [
                "pg_dumpall",
                "--globals-only",
                "--no-role-passwords",
                "-d",
                source.conninfo,
                "-f",
                str(out),
            ],
            source,
        )
        _record_file(run, out, "globals", None, time.monotonic() - t0)
    except PgToolError as exc:
        log.error("globals: %s", exc)
        run.data["errors"].append(f"globals: {exc}")
        out.unlink(missing_ok=True)
        run.save()


def _snapshot_counts(conn, limit: int) -> tuple[dict[str, int], list[str]]:
    """Row numbers per table: exact counts for tables up to `limit`, estimates above it."""
    rows = table_estimates(conn)
    exact: list[str] = []
    if limit > 0:
        for table, estimate in rows.items():
            if estimate <= limit:
                rows[table] = count_rows(conn, table)
                exact.append(table)
    return rows, exact


def _dump_database(run: Run, source, db: str, cfg: Config) -> None:
    target = source.for_db(db)
    out = run.path / f"{_safe_filename(db)}.dump"
    t0 = time.monotonic()
    args = [
        "pg_dump",
        "--format=custom",
        f"--compress={cfg.backup.compress}",
        "-d",
        target.conninfo,
        "-f",
        str(out),
        *cfg.backup.pg_dump_args,
    ]
    try:
        # Hold one read-only snapshot open: count rows in it, and have pg_dump use the
        # same snapshot, so the counts describe exactly the data inside the dump.
        with target.connect(autocommit=False) as conn:
            snapshot = None
            try:
                conn.execute("set transaction isolation level repeatable read, read only")
                snapshot = conn.execute("select pg_export_snapshot()").fetchone()[0]
            except Exception as exc:  # e.g. some managed services or old standbys
                log.warning("  %s: cannot export snapshot (%s); row counts are estimates", db, exc)
                conn.rollback()
            rows, exact = _snapshot_counts(conn, cfg.backup.count_rows_max if snapshot else 0)
            run_tool([*args, f"--snapshot={snapshot}"] if snapshot else args, target)
            conn.rollback()
        _record_file(
            run,
            out,
            "dump",
            db,
            time.monotonic() - t0,
            tables=len(rows),
            table_rows=rows,
            exact_counts=exact,
        )
        log.info("  %s: %s", db, out.name)
    except Exception as exc:  # PgToolError or psycopg errors
        log.error("  %s: %s", db, exc)
        run.data["errors"].append(f"{db}: {exc}")
        out.unlink(missing_ok=True)
        run.save()
