"""Restore a backup into a scratch server and prove the data came back.

For every database in the run:

1. Check the dump against its checksum.
2. Create an empty database on the scratch server (never the server being backed up).
3. pg_restore the dump into it and time how long it takes.
4. Check that every table came back, that row counts match what the source had at backup
   time, that indexes, constraints, views and functions are there, and run any SQL checks
   from the config.
5. Drop the scratch database (kept on failure if keep_on_failure is set).
"""

from __future__ import annotations

import hashlib
import logging
import re
import time
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from .config import Config, RestoreTestConfig, SqlCheck
from .durations import parse_duration
from .manifest import Run, iso, save_state, utcnow
from .pgtools import (
    Endpoint,
    PgToolError,
    count_rows,
    lift_limits,
    list_tables,
    object_counts,
    run_tool,
    server_identity,
    server_info,
    source_endpoint,
    target_endpoint,
)
from .secrets import mask
from .verify import file_problem

log = logging.getLogger(__name__)

MAX_LISTED = 5


class RestoreTestError(Exception):
    """The restore test could not run at all (for example, scratch server unreachable)."""


def scratch_name(database: str, run_id: str) -> str:
    base = re.sub(r"[^a-z0-9_]", "_", database.lower())[:24] or "db"
    # Names that look the same after clean-up still get databases of their own.
    unique = hashlib.sha256(database.encode()).hexdigest()[:5]
    stamp = re.sub(r"[^0-9]", "", run_id)[:14]
    return f"backup_guard_rt_{base}_{unique}_{stamp}"


def _check(name: str, ok: bool, detail: str = "") -> dict[str, Any]:
    return {"name": name, "ok": ok, "detail": detail}


def _drop(target: Endpoint, dbname: str) -> None:
    with target.connect() as conn:
        conn.execute(
            sql.SQL("drop database if exists {} with (force)").format(sql.Identifier(dbname))
        )


def create_database(server: Endpoint, name: str, settings: dict[str, str]) -> str:
    """Create an empty database with the encoding and locale of the original.

    Returns a note when the original locale is not available here, "" otherwise.
    """
    base = sql.SQL("create database {} template template0").format(sql.Identifier(name))
    if not settings:
        attempts = [(base, "")]
    else:
        encoding = sql.SQL(" encoding {}").format(settings["encoding"])
        same = base + encoding
        for option in ("collate", "ctype"):
            if settings.get(option):
                same += sql.SQL(f" lc_{option} {{}}").format(settings[option])
        provider = settings.get("provider", "libc")
        if provider != "libc" and settings.get("locale"):
            same += sql.SQL(f" locale_provider {provider} {provider}_locale {{}}").format(
                settings["locale"]
            )
        plain = base + encoding + sql.SQL(" lc_collate 'C' lc_ctype 'C'")
        note = f"locale {settings.get('locale') or settings.get('collate')} not available here"
        attempts = [(same, ""), (plain, note)]
    with server.connect() as conn:
        for number, (statement, note) in enumerate(attempts, 1):
            try:
                conn.execute(statement)
                return note
            except psycopg.errors.DuplicateDatabase:
                raise
            except psycopg.Error:
                if number == len(attempts):
                    raise
    return ""


def _row_checks(
    restored: Endpoint, entry: dict[str, Any], restored_tables: set[str], rt: RestoreTestConfig
) -> dict[str, Any]:
    """Compare restored row counts with the source.

    Tables counted exactly at backup time (same snapshot as the dump) must match
    exactly. Larger tables only have planner estimates, so they get a tolerance.
    """
    source_rows: dict[str, int] = entry.get("table_rows", {})
    exact_tables = set(entry.get("exact_counts", []))
    off: list[str] = []
    exact_ok = estimated = skipped = 0
    with restored.connect() as conn:
        lift_limits(conn)
        for table, expected in sorted(source_rows.items()):
            if table not in restored_tables:
                continue  # reported by the table check
            if table in exact_tables:
                actual = count_rows(conn, table)
                if actual != expected:
                    off.append(f"{table}: {actual} rows, backup had exactly {expected}")
                else:
                    exact_ok += 1
                continue
            if expected < rt.row_count_min_rows or expected > rt.exact_count_max_rows:
                skipped += 1
                continue
            actual = count_rows(conn, table)
            estimated += 1
            allowed = max(expected * rt.row_count_tolerance, 1)
            if abs(actual - expected) > allowed:
                off.append(f"{table}: {actual} rows, source estimate was {expected}")
    detail = f"{exact_ok} exact match(es), {estimated} compared to estimates, {skipped} skipped"
    if off:
        listed = "; ".join(off[:MAX_LISTED])
        if len(off) > MAX_LISTED:
            listed += f"; and {len(off) - MAX_LISTED} more"
        return _check("row counts", False, f"{listed} ({detail})")
    return _check("row counts", True, detail)


def _object_check(restored: Endpoint, entry: dict[str, Any]) -> dict[str, Any] | None:
    expected: dict[str, int] | None = entry.get("objects")
    if expected is None:  # a 0.1 backup, or pg_dump_args left something out on purpose
        return None
    with restored.connect() as conn:
        actual = object_counts(conn)
    off = [
        f"{actual.get(k, 0)} {k} instead of {n}"
        for k, n in expected.items()
        if n != actual.get(k, 0)
    ]
    if off:
        return _check("indexes, constraints, code", False, "; ".join(off))
    return _check("indexes, constraints, code", True, f"{sum(expected.values())} objects")


def run_sql_checks(
    restored: Endpoint, database: str, checks: list[SqlCheck]
) -> list[dict[str, Any]]:
    results = []
    for chk in (c for c in checks if c.database == database):
        try:
            with restored.connect() as conn:
                row = conn.execute(chk.sql).fetchone()
            ok = bool(row and row[0])
            results.append(
                _check(chk.name, ok, "" if ok else f"returned {row[0] if row else 'no rows'!r}")
            )
        except Exception as exc:
            results.append(_check(chk.name, False, f"query failed: {mask(str(exc)).strip()}"))
    return results


# pg_restore 17 and newer sets this parameter on every server, and older ones refuse it.
_HARMLESS = 'unrecognized configuration parameter "transaction_timeout"'


def _only_harmless(stderr: str) -> bool:
    """True when that setting is all that pg_restore complained about."""
    errors = [line for line in stderr.splitlines() if line.startswith("pg_restore: error:")]
    # Parallel workers print the error as well, but only the first process counts it.
    counted = re.search(r"errors ignored on restore: (\d+)", stderr)
    return (
        bool(counted and errors)
        and all(_HARMLESS in line for line in errors)
        and int(counted[1]) <= len(errors)
    )


def restore_dump(
    path: str, into: Endpoint, timeout: float | None, options: tuple[str, ...] = ()
) -> None:
    try:
        run_tool(["pg_restore", *options, "-d", into.conninfo, path], into, timeout=timeout)
    except PgToolError as exc:
        if not _only_harmless(exc.stderr):
            raise
        log.info("  pg_restore is newer than the server; ignored its transaction_timeout setting")


def restore_database(
    entry: dict[str, Any], run: Run, target: Endpoint, rt: RestoreTestConfig
) -> dict[str, Any]:
    database = entry["database"]
    result: dict[str, Any] = {"database": database, "ok": False, "checks": []}
    checks = result["checks"]

    problem = file_problem(run, entry)
    checks.append(_check("checksum", problem is None, problem or ""))
    if problem:
        return result

    scratch = scratch_name(database, run.run_id)
    restored = target.for_db(scratch)
    t0 = time.monotonic()
    _drop(target, scratch)
    try:
        note = create_database(target, scratch, entry.get("settings") or {})
        try:
            restore_dump(
                str(run.path / entry["name"]),
                restored,
                parse_duration(rt.timeout).total_seconds(),
                ("--no-owner", "--no-acl"),
            )
            checks.append(_check("pg_restore", True, "no errors" + (f"; {note}" if note else "")))
        except PgToolError as exc:
            checks.append(_check("pg_restore", False, str(exc)[-600:]))
        result["restore_s"] = round(time.monotonic() - t0, 1)

        source_rows: dict[str, int] = entry.get("table_rows", {})
        with restored.connect() as conn:
            tables = {t.name for t in list_tables(conn)}
        missing = sorted(set(source_rows) - tables)
        if missing:
            listed = ", ".join(missing[:MAX_LISTED]) + (" ..." if len(missing) > MAX_LISTED else "")
            checks.append(_check("tables", False, f"{len(missing)} missing: {listed}"))
        else:
            checks.append(_check("tables", True, f"all {len(source_rows)} came back"))

        checks.append(_row_checks(restored, entry, tables, rt))
        if (objects := _object_check(restored, entry)) is not None:
            checks.append(objects)
        checks.extend(run_sql_checks(restored, database, rt.checks))
        result["ok"] = all(c["ok"] for c in checks)
    except Exception as exc:
        checks.append(_check("restore", False, mask(str(exc)).strip()))
    finally:
        # The copy holds real data, so it goes even when something unexpected happened.
        if result["ok"] or not rt.keep_on_failure:
            try:
                _drop(target, scratch)
            except Exception as exc:
                result["ok"] = False
                checks.append(_check("clean-up", False, f"{scratch}: {mask(str(exc)).strip()}"))
        else:
            result["kept_database"] = scratch
            log.warning("restore test: kept %s on the scratch server for inspection", scratch)
    result["total_s"] = round(time.monotonic() - t0, 1)
    return result


def scratch_server(cfg: Config) -> Endpoint:
    """The endpoint for restore tests, after making sure it is not the source server."""
    rt = cfg.restore_test
    if rt is None:
        raise RestoreTestError("restore_test is not configured")
    target = target_endpoint(rt.target, rt.password_env)
    try:
        major, _ = server_info(target)
        identity = server_identity(target)
    except Exception as exc:
        raise RestoreTestError(
            f"cannot connect to scratch server {target.describe()}: {mask(str(exc)).strip()}"
        ) from exc
    if major < 13:
        raise RestoreTestError(f"the scratch server is PostgreSQL {major}; 13 or newer is needed")
    if not rt.allow_same_server:
        try:
            same = server_identity(source_endpoint(cfg.source)) == identity
        except Exception:  # the source is down: this backup is needed now, so still test it
            log.warning("cannot reach the source to compare it with the scratch server")
            same = False
        if same:
            raise RestoreTestError(
                f"the scratch server {target.describe()} is the server being backed up; point "
                "restore_test.target at another one, or set restore_test.allow_same_server"
            )
    return target


def log_checks(databases: list[dict[str, Any]]) -> None:
    for db in databases:
        for c in db["checks"]:
            level = logging.INFO if c["ok"] else logging.ERROR
            state = "ok" if c["ok"] else "FAILED"
            log.log(level, "  %s / %s: %s %s", db["database"], c["name"], state, c["detail"])


def run_restore_test(cfg: Config, run: Run) -> dict[str, Any]:
    rt = cfg.restore_test
    target = scratch_server(cfg)
    dumps = [f for f in run.files if f.get("kind") == "dump"]
    if not dumps:
        raise RestoreTestError(f"run {run.run_id} has no database dumps")

    started = utcnow()
    log.info("restore test of %s on %s", run.run_id, target.describe())
    databases = [restore_database(entry, run, target, rt) for entry in dumps]
    # A check for a database that is not in the backup must not pass by being skipped.
    for name in sorted({c.database for c in rt.checks} - {e["database"] for e in dumps}):
        databases.append(
            {
                "database": name,
                "ok": False,
                "checks": [_check("SQL checks", False, "this database is not in the backup")],
            }
        )
    log_checks(databases)
    result = {
        "run_id": run.run_id,
        "type": run.type,
        "source": run.data.get("source"),
        "started_at": iso(started),
        "finished_at": iso(utcnow()),
        "duration_s": round((utcnow() - started).total_seconds(), 1),
        "target": target.describe(),
        "ok": all(d["ok"] for d in databases),
        "databases": databases,
    }
    log.info(
        "restore test of %s: %s in %.1fs",
        run.run_id,
        "passed" if result["ok"] else "FAILED",
        result["duration_s"],
    )
    return result


def save_result(storage: Path, run: Run, result: dict[str, Any]) -> None:
    run.data["restore_test"] = result
    run.save()
    # Also keep the latest result outside the run folder, so pruning the tested run
    # does not erase the restore-test history.
    save_state(storage, run.source_key, f"restore-test.{run.type}", result)
