"""Restore a backup into a scratch server and prove the data came back.

For every database in the run:

1. Create an empty database on the scratch server (never production).
2. pg_restore the dump into it and time how long it takes.
3. Check that every table came back, that row counts are close to what the
   source had at backup time, and run any SQL checks from the config.
4. Drop the scratch database (kept on failure if keep_on_failure is set).
"""

from __future__ import annotations

import logging
import re
import time
from typing import Any

from psycopg import sql

from .config import Config, RestoreTestConfig
from .manifest import LATEST_RESTORE_TEST, Run, iso, utcnow, write_json_atomic
from .pgtools import (
    Endpoint,
    PgToolError,
    count_rows,
    run_tool,
    server_info,
    table_stats,
    target_endpoint,
)

log = logging.getLogger(__name__)

MAX_LISTED = 5


class RestoreTestError(Exception):
    """The restore test could not run at all (for example, scratch server unreachable)."""


def scratch_name(database: str, run_id: str) -> str:
    base = re.sub(r"[^a-z0-9_]", "_", database.lower())[:30] or "db"
    stamp = re.sub(r"[^0-9]", "", run_id)[:14]
    return f"pgguard_rt_{base}_{stamp}"


def _check(name: str, ok: bool, detail: str = "") -> dict[str, Any]:
    return {"name": name, "ok": ok, "detail": detail}


def _drop(target: Endpoint, dbname: str, force: bool) -> None:
    with target.connect() as conn:
        stmt = "drop database if exists {}" + (" with (force)" if force else "")
        conn.execute(sql.SQL(stmt).format(sql.Identifier(dbname)))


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


def _sql_checks(restored: Endpoint, database: str, rt: RestoreTestConfig) -> list[dict[str, Any]]:
    results = []
    for chk in (c for c in rt.checks if c.database == database):
        try:
            with restored.connect() as conn:
                row = conn.execute(chk.sql).fetchone()
            ok = bool(row and row[0])
            results.append(
                _check(chk.name, ok, "" if ok else f"returned {row[0] if row else 'no rows'!r}")
            )
        except Exception as exc:
            results.append(_check(chk.name, False, f"query failed: {exc}"))
    return results


def restore_database(
    entry: dict[str, Any], run: Run, target: Endpoint, rt: RestoreTestConfig, force_drop: bool
) -> dict[str, Any]:
    database = entry["database"]
    scratch = scratch_name(database, run.run_id)
    restored = target.for_db(scratch)
    checks: list[dict[str, Any]] = []
    t0 = time.monotonic()

    _drop(target, scratch, force_drop)
    with target.connect() as conn:
        conn.execute(sql.SQL("create database {}").format(sql.Identifier(scratch)))

    try:
        run_tool(
            [
                "pg_restore",
                "--no-owner",
                "--no-acl",
                "-d",
                restored.conninfo,
                str(run.path / entry["name"]),
            ],
            restored,
        )
        checks.append(_check("pg_restore", True, "no errors"))
    except PgToolError as exc:
        checks.append(_check("pg_restore", False, str(exc)[-600:]))
    restore_seconds = time.monotonic() - t0

    source_rows: dict[str, int] = entry.get("table_rows", {})
    restored_rows = table_stats(restored)
    missing = sorted(set(source_rows) - set(restored_rows))
    if missing:
        listed = ", ".join(missing[:MAX_LISTED]) + (" ..." if len(missing) > MAX_LISTED else "")
        checks.append(_check("tables", False, f"{len(missing)} missing: {listed}"))
    else:
        checks.append(
            _check("tables", True, f"{len(restored_rows)} restored, {len(source_rows)} expected")
        )

    checks.append(_row_checks(restored, entry, set(restored_rows), rt))
    checks.extend(_sql_checks(restored, database, rt))

    ok = all(c["ok"] for c in checks)
    if ok or not rt.keep_on_failure:
        _drop(target, scratch, force_drop)
        kept = None
    else:
        kept = scratch
        log.warning("restore test: kept %s on the scratch server for inspection", scratch)

    for c in checks:
        (log.info if c["ok"] else log.error)(
            "  %s / %s: %s %s", database, c["name"], "ok" if c["ok"] else "FAILED", c["detail"]
        )
    return {
        "database": database,
        "ok": ok,
        "restore_s": round(restore_seconds, 1),
        "total_s": round(time.monotonic() - t0, 1),
        "checks": checks,
        "kept_database": kept,
    }


def run_restore_test(cfg: Config, run: Run) -> dict[str, Any]:
    rt = cfg.restore_test
    if rt is None:
        raise RestoreTestError("restore_test is not configured")
    target = target_endpoint(rt.target, rt.password_env)
    try:
        major, _ = server_info(target)
    except Exception as exc:
        raise RestoreTestError(
            f"cannot connect to scratch server {target.describe()}: {exc}"
        ) from exc

    dumps = [f for f in run.files if f.get("kind") == "dump"]
    if not dumps:
        raise RestoreTestError(f"run {run.run_id} has no database dumps")

    started = utcnow()
    log.info("restore test of %s on %s", run.run_id, target.describe())
    databases = []
    for entry in dumps:
        try:
            databases.append(restore_database(entry, run, target, rt, force_drop=major >= 13))
        except Exception as exc:
            log.error("  %s: %s", entry["database"], exc)
            databases.append(
                {
                    "database": entry["database"],
                    "ok": False,
                    "checks": [_check("restore", False, str(exc))],
                }
            )

    result = {
        "run_id": run.run_id,
        "started_at": iso(started),
        "finished_at": iso(utcnow()),
        "duration_s": round((utcnow() - started).total_seconds(), 1),
        "target": target.describe(),
        "ok": all(d["ok"] for d in databases),
        "databases": databases,
    }
    run.data["restore_test"] = result
    run.save()
    # Also keep the latest result outside the run folder, so pruning the tested run
    # does not erase the restore-test history.
    write_json_atomic(run.path.parent / LATEST_RESTORE_TEST, result)
    log.info(
        "restore test of %s: %s in %.1fs",
        run.run_id,
        "passed" if result["ok"] else "FAILED",
        result["duration_s"],
    )
    return result
