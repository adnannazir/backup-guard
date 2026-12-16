"""Check that a run's files are all there, unchanged, and readable."""

from __future__ import annotations

import logging
import os

from .manifest import Run, iso, sha256_file, utcnow
from .pgtools import Endpoint, PgToolError, run_tool

log = logging.getLogger(__name__)


def verify_run(run: Run, save: bool = True) -> dict:
    """Re-hash every file and ask pg_restore to read each dump's table of contents."""
    problems: list[str] = []
    if not run.ok:
        problems.append(f"run status is {run.status}")
    if not run.files:
        problems.append("manifest lists no files")

    offline = Endpoint(conninfo="", password=None)  # pg_restore --list needs no server
    for entry in run.files:
        path = run.path / entry["name"]
        if not path.is_file():
            problems.append(f"{entry['name']}: missing")
            continue
        size = path.stat().st_size
        if size != entry.get("size"):
            problems.append(f"{entry['name']}: size is {size}, manifest says {entry.get('size')}")
        digest = sha256_file(path)
        if digest != entry.get("sha256"):
            problems.append(f"{entry['name']}: checksum does not match (file changed or corrupted)")
            continue
        if entry.get("kind") == "dump":
            try:
                toc = run_tool(["pg_restore", "--list", str(path)], offline)
                if "TABLE DATA" not in toc and entry.get("tables"):
                    problems.append(f"{entry['name']}: dump contains no table data")
            except PgToolError as exc:
                problems.append(f"{entry['name']}: pg_restore cannot read it: {exc}")

    result = {"ok": not problems, "checked_at": iso(utcnow()), "problems": problems}
    if save and os.access(run.path, os.W_OK):
        run.data["verify"] = result
        run.save()
    for problem in problems:
        log.error("verify %s: %s", run.run_id, problem)
    if not problems:
        log.info("verify %s: ok (%d files)", run.run_id, len(run.files))
    return result
