"""Check that a run's files are all there, unchanged, and readable."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

from .crypto import NoKey
from .engine import engine_for
from .manifest import Run, from_iso, is_good, iso, sha256_file, utcnow
from .physical import physical_problem
from .tools import ToolError

log = logging.getLogger(__name__)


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


def _content_problem(run: Run, entry: dict) -> str | None:
    """Can the file be read to its end, and is it complete?"""
    path = run.path / entry["name"]
    try:
        engine = engine_for(run.data.get("engine"))
        if entry.get("kind") == "dump":
            problem = engine.dump_problem(path, entry)
        elif entry.get("kind") == "globals":
            problem = engine.globals_problem(path)
        else:
            return None
    except NoKey:
        raise
    except ToolError as exc:
        problem = str(exc)
    return f"{entry['name']}: {problem}" if problem else None


def verify_run(run: Run, save: bool = True) -> dict:
    """Re-hash every file and check that it can be read.

    Without the secret key, encrypted files are only compared with their checksums.
    """
    problems: list[str] = []
    unread: str | None = None
    if not run.ok:
        problems.append(f"run status is {run.status}")
        problems += run.data.get("errors", [])
    if not run.files:
        problems.append("manifest lists no files")

    for entry in run.files:
        problem = file_problem(run, entry)
        try:
            problem = problem or _content_problem(run, entry)
        except NoKey as exc:
            unread = str(exc)
        if problem:
            problems.append(problem)

    if run.type == "physical" and not problems:
        try:
            if problem := physical_problem(run):
                problems.append(problem)
        except NoKey as exc:
            unread = str(exc)

    result = {"ok": not problems, "checked_at": iso(utcnow()), "problems": problems}
    if unread:
        result["not_read"] = unread
    if save and run.status != "unreadable" and os.access(run.path, os.W_OK):
        run.data["verify"] = result
        run.save()
    for problem in problems:
        log.error("verify %s: %s", run.run_id, problem)
    if not problems:
        how = ", checksums only: the secret key is not here" if unread else ""
        log.info("verify %s: ok (%d files%s)", run.run_id, len(run.files), how)
    return result


def runs_to_reverify(runs: list[Run], every: timedelta, now: datetime, limit: int = 5) -> list[Run]:
    """Good runs whose last check is too long ago, the most overdue first."""

    def last_check(run: Run) -> datetime:
        return from_iso((run.data.get("verify") or {}).get("checked_at")) or run.started_at

    due = [r for r in runs if is_good(r) and now - last_check(r) >= every]
    return sorted(due, key=last_check)[:limit]
