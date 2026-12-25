"""Restore a backup into a scratch server and prove the data came back.

For every database in the run:

1. Check the dump against its checksum.
2. Create an empty database on the scratch server (never the server being backed up).
3. Load the dump into it and time how long it takes.
4. Check that every table came back, that row counts match what the source had at backup
   time, that indexes, constraints, views and stored code are there, and run any SQL checks
   from the config.
5. Drop the scratch database (kept on failure if keep_on_failure is set).
"""

from __future__ import annotations

import hashlib
import logging
import re
import time
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any

from .config import Config, RestoreTestConfig, SqlCheck
from .durations import parse_duration
from .engine import Engine, Row, engine_for
from .manifest import Run, iso, save_state, utcnow
from .secrets import mask
from .tools import ToolError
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


def missing_tables(entry: dict[str, Any], restored: set[str]) -> str:
    """'' when every table is back."""
    missing = sorted(set(entry.get("table_rows", {})) - restored)
    if not missing:
        return ""
    listed = ", ".join(missing[:MAX_LISTED]) + (" ..." if len(missing) > MAX_LISTED else "")
    return f"{len(missing)} missing: {listed}"


def row_check(
    engine: Engine,
    server: Any,
    name: str,
    entry: dict[str, Any],
    restored_tables: set[str],
    rt: RestoreTestConfig,
) -> dict[str, Any]:
    """Compare restored row counts with the source.

    Tables counted exactly at backup time (same snapshot as the dump) must match
    exactly. Larger tables only have planner estimates, so they get a tolerance.
    """
    source_rows: dict[str, int] = entry.get("table_rows", {})
    exact_tables = set(entry.get("exact_counts", []))
    off: list[str] = []
    exact_ok = estimated = skipped = 0
    with engine.row_counter(server, name) as count_rows:
        for table, expected in sorted(source_rows.items()):
            if table not in restored_tables:
                continue  # reported by the table check
            if table in exact_tables:
                actual = count_rows(table)
                if actual != expected:
                    off.append(f"{table}: {actual} rows, backup had exactly {expected}")
                else:
                    exact_ok += 1
                continue
            if expected < rt.row_count_min_rows or expected > rt.exact_count_max_rows:
                skipped += 1
                continue
            actual = count_rows(table)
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


def object_check(
    engine: Engine, server: Any, name: str, entry: dict[str, Any], left_out: dict[str, int]
) -> dict[str, Any] | None:
    expected: dict[str, int] | None = entry.get("objects")
    if expected is None:  # a 0.1 backup, or the dump arguments left something out on purpose
        return None
    actual = engine.objects(server, name)
    off = [
        f"{actual.get(k, 0)} {k} instead of {n}"
        for k, n in expected.items()
        if n != actual.get(k, 0) + left_out.get(k, 0)
    ]
    if off:
        return _check(engine.object_label, False, "; ".join(off))
    total = sum(expected.values()) - sum(left_out.values())
    return _check(engine.object_label, True, f"{total} objects")


def run_sql_checks(
    fetch_one: Callable[[str], Row | None], database: str, checks: list[SqlCheck]
) -> list[dict[str, Any]]:
    results = []
    for chk in (c for c in checks if c.database == database):
        try:
            row = fetch_one(chk.sql)
            ok = bool(row and row[0])
            results.append(
                _check(chk.name, ok, "" if ok else f"returned {row[0] if row else 'no rows'!r}")
            )
        except Exception as exc:
            results.append(_check(chk.name, False, f"query failed: {mask(str(exc)).strip()}"))
    return results


def restore_database(
    engine: Engine, entry: dict[str, Any], run: Run, target: Any, rt: RestoreTestConfig
) -> dict[str, Any]:
    database = entry["database"]
    result: dict[str, Any] = {"database": database, "ok": False, "checks": []}
    checks = result["checks"]

    problem = file_problem(run, entry)
    checks.append(_check("checksum", problem is None, problem or ""))
    if problem:
        return result

    scratch = scratch_name(database, run.run_id)
    t0 = time.monotonic()
    engine.drop_database(target, scratch)
    try:
        note = engine.create_database(target, scratch, entry.get("settings") or {})
        left_out: dict[str, int] = {}
        try:
            loaded = engine.load(
                target,
                scratch,
                run.path / entry["name"],
                entry,
                timeout=parse_duration(rt.timeout).total_seconds(),
                keep_owners=False,
                scratch=True,
            )
            left_out = loaded.left_out
            notes = "; ".join(n for n in ("no errors", note, loaded.note) if n)
            checks.append(_check(engine.load_tool, True, notes))
        except ToolError as exc:
            checks.append(_check(engine.load_tool, False, str(exc)[-600:]))
        result["restore_s"] = round(time.monotonic() - t0, 1)

        tables = engine.tables(target, scratch)
        missing = missing_tables(entry, tables)
        count = len(entry.get("table_rows", {}))
        checks.append(_check("tables", not missing, missing or f"all {count} came back"))

        checks.append(row_check(engine, target, scratch, entry, tables, rt))
        if (objects := object_check(engine, target, scratch, entry, left_out)) is not None:
            checks.append(objects)
        checks.extend(
            run_sql_checks(partial(engine.fetch_one, target, scratch), database, rt.checks)
        )
        result["ok"] = all(c["ok"] for c in checks)
    except Exception as exc:
        checks.append(_check("restore", False, mask(str(exc)).strip()))
    finally:
        # The copy holds real data, so it goes even when something unexpected happened.
        if result["ok"] or not rt.keep_on_failure:
            try:
                engine.drop_database(target, scratch)
            except Exception as exc:
                result["ok"] = False
                checks.append(_check("clean-up", False, f"{scratch}: {mask(str(exc)).strip()}"))
        else:
            result["kept_database"] = scratch
            log.warning("restore test: kept %s on the scratch server for inspection", scratch)
    result["total_s"] = round(time.monotonic() - t0, 1)
    return result


def scratch_server(cfg: Config, engine: Engine | None = None) -> Any:
    """The endpoint for restore tests, after making sure it is not the source server."""
    rt = cfg.restore_test
    if rt is None:
        raise RestoreTestError("restore_test is not configured")
    engine = engine or engine_for(cfg.source.engine)
    target = engine.target(rt.target, rt.password_env)
    try:
        version, text = engine.version(target)
        identity = engine.identity(target)
    except Exception as exc:
        raise RestoreTestError(
            f"cannot connect to scratch server {target.describe()}: {mask(str(exc)).strip()}"
        ) from exc
    if version < engine.oldest_scratch:
        oldest = ".".join(map(str, engine.oldest_scratch))
        raise RestoreTestError(
            f"the scratch server is {engine.title} {text}; {oldest} or newer is needed"
        )
    if not rt.allow_same_server:
        try:
            same = engine.same_server(engine.identity(engine.source(cfg.source)), identity)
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
    engine = engine_for(run.data.get("engine"))
    if engine.name != cfg.source.engine:
        raise RestoreTestError(
            f"backup {run.run_id} is from {engine.title}, but source.engine is {cfg.source.engine}"
        )
    target = scratch_server(cfg, engine)
    dumps = [f for f in run.files if f.get("kind") == "dump"]
    if not dumps:
        raise RestoreTestError(f"run {run.run_id} has no database dumps")

    started = utcnow()
    log.info("restore test of %s on %s", run.run_id, target.describe())
    databases = [restore_database(engine, entry, run, target, rt) for entry in dumps]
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
