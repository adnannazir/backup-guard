"""Backup runs on disk and their manifests.

Layout under the storage folder:

    2026-12-15T020000Z/          one folder per run (UTC time it started)
        manifest.json            what was backed up, sizes, checksums, results
        globals.sql              roles and tablespaces (pg_dumpall --globals-only)
        shop.dump                one custom-format dump per database
    2026-12-16T020000Z.partial/  a run still in progress (or one that crashed)

A run folder is renamed from .partial to its final name only after every
file is written and its manifest says how it went, so a half-written run
never looks like a finished one.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

MANIFEST = "manifest.json"
LATEST_RESTORE_TEST = "restore-test-latest.json"
PARTIAL_SUFFIX = ".partial"
RUN_ID_FORMAT = "%Y-%m-%dT%H%M%SZ"
SCHEMA_VERSION = 1


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def new_run_id(now: datetime | None = None) -> str:
    return (now or utcnow()).astimezone(timezone.utc).strftime(RUN_ID_FORMAT)


def parse_run_id(run_id: str) -> datetime:
    return datetime.strptime(run_id, RUN_ID_FORMAT).replace(tzinfo=timezone.utc)


def iso(dt: datetime | None) -> str | None:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds") if dt else None


def from_iso(text: str | None) -> datetime | None:
    return datetime.fromisoformat(text) if text else None


def sha256_file(path: Path, chunk: int = 4 * 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while block := fh.read(chunk):
            digest.update(block)
    return digest.hexdigest()


def fsync_path(path: Path) -> None:
    """Force a file, or the entries of a folder, onto the disk."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_json_atomic(path: Path, data: dict[str, Any], mode: int = 0o600) -> None:
    fd, tmp = tempfile.mkstemp(prefix=".tmp-", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as fh:
            json.dump(data, fh, indent=2, sort_keys=False)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


@dataclass
class Run:
    """One backup run folder and its manifest."""

    path: Path
    data: dict[str, Any] = field(default_factory=dict)

    @property
    def run_id(self) -> str:
        return self.path.name.removesuffix(PARTIAL_SUFFIX)

    @property
    def started_at(self) -> datetime:
        started = from_iso(self.data.get("started_at"))
        return started or parse_run_id(self.run_id)

    @property
    def finished_at(self) -> datetime | None:
        return from_iso(self.data.get("finished_at"))

    @property
    def status(self) -> str:
        if self.path.name.endswith(PARTIAL_SUFFIX):
            return "partial"
        return self.data.get("status", "unknown")

    @property
    def ok(self) -> bool:
        return self.status == "ok"

    @property
    def verified(self) -> bool:
        return bool(self.data.get("verify", {}).get("ok"))

    @property
    def files(self) -> list[dict[str, Any]]:
        return self.data.get("files", [])

    @property
    def size_bytes(self) -> int:
        return sum(int(f.get("size", 0)) for f in self.files)

    @property
    def restore_test(self) -> dict[str, Any] | None:
        return self.data.get("restore_test")

    def save(self) -> None:
        write_json_atomic(self.path / MANIFEST, self.data)

    @classmethod
    def load(cls, path: Path) -> Run:
        manifest = path / MANIFEST
        data: dict[str, Any] = {}
        if manifest.is_file():
            try:
                data = json.loads(manifest.read_text())
            except json.JSONDecodeError:
                data = {"status": "failed", "errors": ["manifest.json is not valid JSON"]}
        elif not path.name.endswith(PARTIAL_SUFFIX):
            data = {"status": "failed", "errors": ["manifest.json is missing"]}
        return cls(path=path, data=data)


def list_runs(storage: Path, include_partial: bool = False) -> list[Run]:
    """All runs, oldest first."""
    if not storage.is_dir():
        return []
    runs = []
    for child in storage.iterdir():
        if not child.is_dir() or child.name.startswith("."):
            continue
        name = child.name.removesuffix(PARTIAL_SUFFIX)
        try:
            parse_run_id(name)
        except ValueError:
            continue  # not ours; leave it alone
        if child.name.endswith(PARTIAL_SUFFIX) and not include_partial:
            continue
        runs.append(Run.load(child))
    runs.sort(key=lambda r: r.run_id)
    return runs


def find_run(storage: Path, run_id: str | None) -> Run | None:
    """A run by id, or the newest successful one when run_id is None."""
    runs = list_runs(storage)
    if run_id:
        return next((r for r in runs if r.run_id == run_id), None)
    good = [r for r in runs if r.ok]
    return good[-1] if good else None
