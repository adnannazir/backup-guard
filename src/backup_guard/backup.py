"""Logical backups with pg_dump (custom format) and pg_dumpall --globals-only."""

from __future__ import annotations

import logging
import os
import shutil
import time
from pathlib import Path

from . import __version__
from .config import Config
from .durations import human_size, parse_duration
from .manifest import (
    PARTIAL_SUFFIX,
    SCHEMA_VERSION,
    Run,
    find_run,
    fsync_path,
    iso,
    list_runs,
    new_run_id,
    sha256_file,
    utcnow,
)
from .pgtools import (
    Endpoint,
    PgToolError,
    archive_table_names,
    count_rows,
    database_settings,
    lift_limits,
    list_databases,
    list_tables,
    object_counts,
    run_tool,
    server_info,
    source_endpoint,
    tool_major_version,
)
from .secrets import mask

log = logging.getLogger(__name__)

# pg_dump options that leave something out on purpose, so a restore cannot match the source.
_LEAVES_OUT_LONG = (
    "--table --exclude --schema --extension --filter --no-unlogged --no-blobs --no-large-objects"
).split()
_LEAVES_OUT_SHORT = ("-t", "-T", "-n", "-N", "-e", "-B")


def leaves_something_out(pg_dump_args: list[str]) -> bool:
    return any(
        arg.startswith(tuple(_LEAVES_OUT_LONG) if arg.startswith("--") else _LEAVES_OUT_SHORT)
        for arg in pg_dump_args
    )


class BackupError(Exception):
    """The run could not start (no space, no connection, wrong client version)."""


def dump_filenames(databases: list[str]) -> dict[str, str]:
    """A file name for every database. Names that would become the same get a number."""
    names: dict[str, str] = {}
    for db in databases:
        base = "".join(ch if ch.isalnum() or ch in "-_." else "_" for ch in db)[:100] or "db"
        name, number = f"{base}.dump", 2
        while name.lower() in (taken.lower() for taken in names.values()):
            name, number = f"{base}~{number}.dump", number + 1
        names[db] = name
    return names


def check_free_space(storage: Path, min_free_gb: float) -> float:
    free_gb = shutil.disk_usage(storage).free / 1024**3
    if free_gb < min_free_gb:
        raise BackupError(
            f"only {free_gb:.1f} GB free in {storage}, need at least {min_free_gb:g} GB"
        )
    return free_gb


def prepare_storage(cfg: Config) -> None:
    mount = cfg.backup.require_mount
    if mount and not os.path.ismount(mount):
        raise BackupError(f"{mount} is not mounted; nothing was written")
    cfg.backup.storage.mkdir(mode=0o700, parents=True, exist_ok=True)


def start_run(cfg: Config, kind: str, details: dict) -> Run:
    """Create the .partial folder of a new run. The caller holds the storage lock."""
    storage = cfg.backup.storage
    previous = find_run(list_runs(storage, source_key=cfg.source.key), None, kind)
    if previous and shutil.disk_usage(storage).free < previous.size_bytes * 1.1:
        log.warning(
            "the last %s backup took %s and less than that is free",
            kind,
            human_size(previous.size_bytes),
        )
    started = utcnow()
    run_id = new_run_id(started)
    # Run ids have one-second resolution; wait for a free one if runs come back to back.
    while (storage / run_id).exists() or (storage / f"{run_id}{PARTIAL_SUFFIX}").exists():
        time.sleep(0.2)
        started = utcnow()
        run_id = new_run_id(started)
    partial = storage / f"{run_id}{PARTIAL_SUFFIX}"
    partial.mkdir(mode=0o700)
    run = Run(
        path=partial,
        data={
            "schema": SCHEMA_VERSION,
            "tool_version": __version__,
            "run_id": run_id,
            "type": kind,
            "started_at": iso(started),
            "finished_at": None,
            "status": "running",
            **details,
            "files": [],
            "errors": [],
        },
    )
    run.save()
    return run


def finish_run(run: Run) -> None:
    """Record the result and give the folder its final name, all of it safely on disk."""
    finished = utcnow()
    run.data["finished_at"] = iso(finished)
    run.data["duration_s"] = round((finished - run.started_at).total_seconds(), 1)
    run.data["status"] = "ok" if not run.data["errors"] else "failed"
    run.save()
    fsync_path(run.path)
    final = run.path.with_name(run.run_id)
    run.path.rename(final)
    run.path = final
    fsync_path(final.parent)
    log.info(
        "backup %s finished: %s, %d file(s), %d error(s)",
        run.run_id,
        run.data["status"],
        len(run.files),
        len(run.data["errors"]),
    )


def abandon_run(run: Run) -> None:
    """Remove the files of a run that crashed, so they don't fill the disk."""
    if run.path.name.endswith(PARTIAL_SUFFIX):
        shutil.rmtree(run.path, ignore_errors=True)


def record_file(
    run: Run, path: Path, kind: str, database: str | None, seconds: float, **extra
) -> None:
    path.chmod(0o600)
    fsync_path(path)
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


def run_backup(cfg: Config) -> Run:
    prepare_storage(cfg)
    check_free_space(cfg.backup.storage, cfg.backup.min_free_space_gb)

    source = source_endpoint(cfg.source)
    try:
        server_major, server_version = server_info(source)
    except Exception as exc:
        raise BackupError(f"cannot connect to {source.describe()}: {mask(str(exc))}") from exc
    client_major = tool_major_version("pg_dump")
    if client_major < server_major:
        raise BackupError(
            f"pg_dump {client_major} cannot back up a PostgreSQL {server_major} server; "
            f"use client tools version {server_major} or newer"
        )

    if cfg.source.databases == "all":
        databases = list_databases(source, cfg.source.exclude)
    else:
        databases = list(dict.fromkeys(cfg.source.databases))
    if not databases:
        raise BackupError("no databases to back up")

    run = start_run(
        cfg,
        "logical",
        {
            "source": source.describe(),
            "server_version": server_version,
            "client_version": client_major,
            "databases": databases,
        },
    )
    log.info("backup %s: %d database(s) from %s", run.run_id, len(databases), source.describe())
    try:
        if cfg.backup.include_globals:
            _dump_globals(run, source, cfg)
        names = dump_filenames(databases)
        for db in databases:
            _dump_database(run, source, db, names[db], cfg)
        finish_run(run)
    except BaseException:
        abandon_run(run)
        raise
    return run


def _dump_globals(run: Run, source: Endpoint, cfg: Config) -> None:
    out = run.path / "globals.sql"
    t0 = time.monotonic()
    args = ["pg_dumpall", "--globals-only", "-d", source.conninfo, "-f", str(out)]
    if not cfg.backup.include_role_passwords:
        args.append("--no-role-passwords")  # lets a non-superuser back up roles
    try:
        run_tool(args, source, timeout=parse_duration(cfg.backup.timeout).total_seconds())
        record_file(run, out, "globals", None, time.monotonic() - t0)
    except PgToolError as exc:
        log.error("globals: %s", exc)
        run.data["errors"].append(f"globals: {exc}")
        out.unlink(missing_ok=True)
        run.save()


def _describe_source(conn, cfg: Config, snapshot: bool) -> dict:
    """What a restore of this database must bring back."""
    limit = cfg.backup.count_rows_max if snapshot else 0
    tables = list_tables(conn)
    rows: dict[str, int] = {}
    exact: list[str] = []
    for table in tables:
        if limit > 0 and table.estimate <= limit:
            rows[table.name] = count_rows(conn, table.name)
            exact.append(table.name)
        else:
            rows[table.name] = table.estimate
    info = {"tables": len(tables), "table_rows": rows, "exact_counts": exact}
    if not leaves_something_out(cfg.backup.pg_dump_args):
        info["objects"] = object_counts(conn)
    info["settings"] = database_settings(conn)
    info["_tables"] = tables
    return info


def _compare_with_archive(info: dict, out: Path, cfg: Config) -> None:
    """Every table must be in the dump, unless the user's own pg_dump_args left it out."""
    toc = run_tool(["pg_restore", "--list", str(out)], Endpoint(conninfo=""))
    in_dump = archive_table_names(toc)
    absent = [
        t.name
        for t in info.pop("_tables")
        if " ".join(f"{t.schema} {t.table}".splitlines()) not in in_dump
    ]
    if not absent:
        return
    if "objects" in info:
        listed = ", ".join(absent[:5]) + (" ..." if len(absent) > 5 else "")
        raise PgToolError(f"pg_dump left out {len(absent)} table(s): {listed}")
    log.info("  %d table(s) left out by pg_dump_args", len(absent))
    info["excluded_tables"] = absent
    for name in absent:
        info["table_rows"].pop(name)
    info["exact_counts"] = [n for n in info["exact_counts"] if n in info["table_rows"]]
    info["tables"] = len(info["table_rows"])


def _dump_database(run: Run, source: Endpoint, db: str, filename: str, cfg: Config) -> None:
    target = source.for_db(db)
    out = run.path / filename
    t0 = time.monotonic()
    lock_ms = int(parse_duration(cfg.backup.lock_timeout).total_seconds() * 1000)
    args = [
        "pg_dump",
        "--format=custom",
        f"--compress={cfg.backup.compress}",
        f"--lock-wait-timeout={lock_ms}",
        "-d",
        target.conninfo,
        "-f",
        str(out),
        *cfg.backup.pg_dump_args,
    ]
    try:
        # Hold one read-only snapshot open: count rows in it, and have pg_dump use the
        # same snapshot, so the counts describe exactly the data inside the dump.
        conn = target.connect()
        try:
            lift_limits(conn)
            conn.execute(f"set lock_timeout = {lock_ms}")
            conn.execute("begin isolation level repeatable read, read only")
            try:
                snapshot = conn.execute("select pg_export_snapshot()").fetchone()[0]
                args.append(f"--snapshot={snapshot}")
            except Exception as exc:  # some managed services don't allow it
                log.warning("  %s: cannot export snapshot (%s); row counts are estimates", db, exc)
                conn.execute("rollback")
                snapshot = None
            info = _describe_source(conn, cfg, snapshot=bool(snapshot))
            run_tool(args, target, timeout=parse_duration(cfg.backup.timeout).total_seconds())
        finally:
            conn.close()  # never raises, so losing this connection cannot spoil a good dump
        _compare_with_archive(info, out, cfg)
        record_file(run, out, "dump", db, time.monotonic() - t0, **info)
        log.info("  %s: %s", db, out.name)
    except Exception as exc:  # PgToolError, psycopg errors, disk full
        message = mask(str(exc)).strip()
        log.error("  %s: %s", db, message)
        run.data["errors"].append(f"{db}: {message}")
        out.unlink(missing_ok=True)
        run.save()
