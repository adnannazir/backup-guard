"""Check that a run's files are all there, unchanged, and readable."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

from .manifest import Run, from_iso, is_good, iso, sha256_file, utcnow
from .pgtools import Endpoint, PgToolError, archive_table_names, run_tool
from .physical import physical_problem

log = logging.getLogger(__name__)

GLOBALS_END = b"PostgreSQL database cluster dump complete"


def file_problem(run: Run, entry: dict) -> str | None:
    """Compare one file with its size and checksum in the manifest."""
    path = run.path / entry["name"]
    try:
        size = path.stat().st_size
        if size != entry.get("size"):
            return f"{entry['name']}: size is {size}, manifest says {entry.get('size')}"
        if sha256_file(path) != entry.get("sha256"):
            return f"{entry['name']}: checksum does not match (file changed or corrupted)"
    except FileNotFoundError:
        return f"{entry['name']}: missing"
    except OSError as exc:
        return f"{entry['name']}: cannot be read: {exc.strerror}"
    return None


def _dump_problem(run: Run, entry: dict) -> str | None:
    try:
        offline = Endpoint(conninfo="")  # pg_restore --list needs no server
        toc = run_tool(["pg_restore", "--list", str(run.path / entry["name"])], offline)
    except PgToolError as exc:
        return f"{entry['name']}: pg_restore cannot read it: {exc}"
    if entry.get("tables") and not archive_table_names(toc):
        return f"{entry['name']}: dump contains no table data"
    return None


def _globals_problem(run: Run, entry: dict) -> str | None:
    with (run.path / entry["name"]).open("rb") as fh:
        fh.seek(max(0, entry["size"] - 400))
        if GLOBALS_END not in fh.read():
            return f"{entry['name']}: is not complete"
    return None


def verify_run(run: Run, save: bool = True) -> dict:
    """Re-hash every file and check that the PostgreSQL tools can read it."""
    problems: list[str] = []
    if not run.ok:
        problems.append(f"run status is {run.status}")
        problems += run.data.get("errors", [])
    if not run.files:
        problems.append("manifest lists no files")

    checks = {"dump": _dump_problem, "globals": _globals_problem}
    for entry in run.files:
        problem = file_problem(run, entry)
        if problem is None and (check := checks.get(entry.get("kind"))):
            problem = check(run, entry)
        if problem:
            problems.append(problem)

    if run.type == "physical" and not problems and (problem := physical_problem(run)):
        problems.append(problem)

    result = {"ok": not problems, "checked_at": iso(utcnow()), "problems": problems}
    if save and run.status != "unreadable" and os.access(run.path, os.W_OK):
        run.data["verify"] = result
        run.save()
    for problem in problems:
        log.error("verify %s: %s", run.run_id, problem)
    if not problems:
        log.info("verify %s: ok (%d files)", run.run_id, len(run.files))
    return result


def runs_to_reverify(runs: list[Run], every: timedelta, now: datetime, limit: int = 5) -> list[Run]:
    """Good runs whose last check is too long ago, the most overdue first."""

    def last_check(run: Run) -> datetime:
        return from_iso((run.data.get("verify") or {}).get("checked_at")) or run.started_at

    due = [r for r in runs if is_good(r) and now - last_check(r) >= every]
    return sorted(due, key=last_check)[:limit]
