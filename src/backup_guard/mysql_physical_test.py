"""What is done with a full copy of a MySQL or MariaDB server: test it, or take it to a moment.

The restore test:

1. Unpack the copy into a private folder, comparing it with the manifest.
2. Start a server on it that nobody else can reach: see mysql_server.py.
3. Look into every database, and let the server check every table, which reads all of its pages.
4. Run the SQL checks from the config, stop the server and delete the copy.

Recovery to an exact moment starts such a copy as well, replays the binary log in it, and stops it
again. What is left is a data directory that is ready to be used.
"""

from __future__ import annotations

import logging
import shutil
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from typing import Any

from .binlog import BinlogError
from .config import Config, PhysicalTestConfig
from .durations import human_duration, human_size, parse_duration
from .manifest import Run, iso, utcnow
from .mysql import explain, list_tables, mysql_errors
from .mysql_moment import user_databases
from .mysql_physical import (
    layout,
    program_for,
    room_for,
    temporary_folder,
    unpack_copy,
    work_folder,
)
from .mysql_recovery import Plan, Recovered, replay
from .mysql_server import LocalServer
from .mysqltools import Endpoint, query, quote
from .physical import ArchiveError
from .restore_test import RestoreTestError, _check, log_checks, run_sql_checks
from .secrets import mask
from .tools import ToolError

log = logging.getLogger(__name__)

# The others cannot be checked, or are read from somewhere else.
_CHECKED = ("InnoDB", "MyISAM", "Aria", "ARCHIVE", "CSV", "ROCKSDB")


def _start_limit(cfg: Config) -> float:
    return parse_duration(cfg.physical.restore_test.start_timeout).total_seconds()


def server_for(
    run: Run, data: Path, root: Path, bin_dir: Path | None, limit: float, *extra: str
) -> LocalServer:
    return LocalServer(program_for(run, bin_dir), data, root, layout(run), limit, extra)


@contextmanager
def started_copy(cfg: Config, run: Run) -> Iterator[LocalServer]:
    """A copy that is unpacked, started, and deleted afterwards. Raises ToolError, ArchiveError."""
    program_for(run, cfg.physical.restore_test.bin_dir)  # before all the work
    need = room_for(int(run.data.get("cluster_bytes") or 0))
    with temporary_folder(cfg, need) as root:
        data = root / "data"
        unpack_copy(run, data)
        with server_for(
            run, data, root, cfg.physical.restore_test.bin_dir, _start_limit(cfg)
        ) as server:
            yield server


# ----------------------------------------------------------------------------- the restore test


def _check_tables(server: Endpoint, name: str, tables: list[tuple[str, str, int]], end: float):
    """CHECK TABLE reads every page of a table and all of its indexes."""
    bad = []
    count = 0
    with server.connect(name) as conn:
        for table, engine, _ in tables:
            if engine not in _CHECKED:
                continue
            if time.monotonic() > end:
                raise ToolError("checking the tables took too long (restore_test.timeout)")
            try:
                said = query(conn, f"check table {quote(table)}")
            except mysql_errors() as exc:  # InnoDB ends the server when it cannot read a page
                return _check("table check", False, f"{table}: {explain(exc)}")
            count += 1
            if said[-1][2] != "status" or said[-1][3] not in ("OK", "Table is already up to date"):
                bad.append(f"{table}: {said[-1][3]}")
    detail = "; ".join(bad[:3]) if bad else f"{count} table(s), every page is good"
    return _check("table check", not bad, detail)


def _fetch_one(server: Endpoint, name: str, sql: str) -> tuple | None:
    with server.connect(name) as conn:
        rows = query(conn, sql)
    return rows[0] if rows else None


def _look_inside(
    run: Run, server: Endpoint, rt: PhysicalTestConfig, end: float
) -> list[dict[str, Any]]:
    with server.connect() as conn:
        found = user_databases(conn)
    results = []
    for name in sorted(set(run.data.get("databases") or []) | set(found)):
        checks = []
        if name not in found:
            checks.append(_check("database", False, "missing from the copy"))
        else:
            try:
                with server.connect(name) as conn:
                    tables = list_tables(conn, name)
                checks.append(_check("opens", True, f"{len(tables)} table(s)"))
                checks.append(_check_tables(server, name, tables, end))
                checks += run_sql_checks(partial(_fetch_one, server, name), name, rt.checks)
            except (ToolError, mysql_errors()) as exc:
                text = explain(exc) if isinstance(exc, mysql_errors()) else str(exc)
                checks.append(_check("opens", False, mask(text)))
        results.append({"database": name, "ok": all(c["ok"] for c in checks), "checks": checks})
    for name in sorted({c.database for c in rt.checks} - {r["database"] for r in results}):
        missing = _check("SQL checks", False, "this database is not in the backup")
        results.append({"database": name, "ok": False, "checks": [missing]})
    return results


def _test_copy(
    cfg: Config, run: Run, root: Path, databases: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Appends to `databases`; returns the checks about the server as a whole."""
    rt = cfg.physical.restore_test
    end = time.monotonic() + parse_duration(rt.timeout).total_seconds()
    checks: list[dict[str, Any]] = []
    data = root / "data"
    try:
        files = unpack_copy(run, data)
        size = human_size(run.data["cluster_bytes"])
        checks.append(_check("files", True, f"{files} files, {size}, all as they were saved"))
        with server_for(run, data, root, rt.bin_dir, _start_limit(cfg)) as server:
            checks.append(_check("starts", True, f"open after {server.started_in:.1f}s"))
            databases += _look_inside(run, server.endpoint, rt, end)
        checks.append(_check("stops", True, "in good order"))
    except (ArchiveError, ToolError, OSError, mysql_errors()) as exc:
        text = explain(exc) if isinstance(exc, mysql_errors()) else str(exc)
        checks.append(_check("restore", False, mask(text).strip()[-800:]))
    return checks


def run_copy_test(cfg: Config, run: Run) -> dict[str, Any]:
    """Raises RestoreTestError when the test cannot be done; that says nothing about the copy."""
    if cfg.physical is None:
        raise RestoreTestError("physical is not configured")
    started = utcnow()
    databases: list[dict[str, Any]] = []
    need = room_for(int(run.data.get("cluster_bytes") or 0))
    log.info("restore test of physical backup %s in %s", run.run_id, work_folder(cfg))
    try:
        program = program_for(run, cfg.physical.restore_test.bin_dir)
        with temporary_folder(cfg, need) as root:
            whole = _test_copy(cfg, run, root, databases)
    except ToolError as exc:
        raise RestoreTestError(str(exc)) from exc
    databases.insert(
        0, {"database": "whole server", "ok": all(c["ok"] for c in whole), "checks": whole}
    )
    log_checks(databases)
    title = "MariaDB" if program.mariadb else "MySQL"
    result = {
        "run_id": run.run_id,
        "type": run.type,
        "source": run.data.get("source"),
        "started_at": iso(started),
        "finished_at": iso(utcnow()),
        "duration_s": round((utcnow() - started).total_seconds(), 1),
        "target": f"temporary {title} {program.text}",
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


# ----------------------------------------------------------------------------- real restores


def spare_memory() -> int:
    """A quarter of what is free, for a recovery that someone is waiting for."""
    free = 0
    try:
        found = dict(line.split(":") for line in Path("/proc/meminfo").read_text().splitlines())
        free = int(found["MemAvailable"].split()[0]) * 1024
        limit = Path("/sys/fs/cgroup/memory.max").read_text().strip()  # in a container
        free = free if limit == "max" else min(free, int(limit))
    except (OSError, KeyError, ValueError):
        pass
    return min(max(free // 4, 256 * 1024**2), 8 * 1024**3)


def restore_folder(
    run: Run,
    data: Path,
    *,
    plan: Plan | None = None,
    bin_dir: Path | None = None,
    step: Callable[[str], None] = log.info,
) -> list[str]:
    """Unpack a copy into an empty folder and, with a plan, take it to the chosen moment.

    Returns what to tell the user. Raises ToolError, ArchiveError and BinlogError.
    """
    root = data.with_name(f"{data.name}.recovery")
    if plan:
        program_for(run, bin_dir)
        if root.exists():
            raise ToolError(f"{root} is there already, from a restore that was interrupted")
    files = unpack_copy(run, data)
    step(f"unpacked {files} files, {human_size(run.data['cluster_bytes'])}, all as saved")
    if not plan:
        return []
    began = time.monotonic()
    root.mkdir(mode=0o700)  # next to the copy: replaying may need a lot of temporary space
    try:
        memory = f"--innodb-buffer-pool-size={spare_memory()}"
        with server_for(run, data, root, bin_dir, 24 * 3600, memory) as server:
            step(f"started the copy with {server.program.path}, for this computer only")
            done = replay(plan, server.endpoint)
            server.forget_account()
    except (ToolError, BinlogError, mysql_errors()) as exc:
        text = explain(exc) if isinstance(exc, mysql_errors()) else str(exc)
        raise ToolError(f"{text}. {data} is not at that moment, so do not use it") from exc
    finally:
        shutil.rmtree(root, ignore_errors=True)
    return [*_told(plan, done, time.monotonic() - began), "stopped it again"]


def _told(plan: Plan, done: Recovered, seconds: float) -> list[str]:
    lines = [
        f"replayed {done.result.transactions} transaction(s) and {done.result.statements} "
        f"statement(s), up to {done.result.end or plan.start}, in {human_duration(seconds)}"
    ]
    if done.views:
        lines.append(f"views that read from something not here: {', '.join(done.views[:10])}")
    return lines
