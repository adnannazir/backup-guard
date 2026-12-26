"""Backup runs on disk and their manifests.

Layout under the storage folder:

    2026-12-15T020000Z/          one folder per run (UTC time it started)
        manifest.json            what was backed up, sizes, checksums, results
        globals.sql              roles and tablespaces (pg_dumpall --globals-only)
        shop.dump                one custom-format dump per database
    2026-12-16T020000Z.partial/  a run still in progress (or one that crashed)
    state/                       latest restore test and off-site copy, per server

A run folder is renamed from .partial to its final name only after every
file is written and its manifest says how it went, so a half-written run
never looks like a finished one.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

MANIFEST = "manifest.json"
STATE_DIR = "state"
LATEST_RESTORE_TEST = "restore-test-latest.json"  # written by 0.1
PARTIAL_SUFFIX = ".partial"
RUN_ID_FORMAT = "%Y-%m-%dT%H%M%SZ"
SCHEMA_VERSION = 2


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


def _state_path(storage: Path, source_key: str, name: str) -> Path:
    slug = re.sub(r"[^A-Za-z0-9.-]", "_", source_key) or "unknown"
    return storage / STATE_DIR / f"{slug}.{name}.json"


def save_state(storage: Path, source_key: str, name: str, data: dict[str, Any]) -> None:
    """Facts that must outlive the run they came from, one small file each."""
    path = _state_path(storage, source_key, name)
    path.parent.mkdir(mode=0o700, exist_ok=True)
    write_json_atomic(path, data)


def load_state(storage: Path, source_key: str, name: str) -> dict[str, Any] | None:
    paths = [_state_path(storage, source_key, name)]
    if name == "restore-test.logical":
        paths.append(storage / LATEST_RESTORE_TEST)  # where 0.1 kept it
    for path in paths:
        try:
            data = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        if isinstance(data, dict):
            return data
    return None


def is_plain_name(name: object) -> bool:
    """True for a bare file name. Manifests can come from remote storage: never trust paths."""
    return (
        isinstance(name, str)
        and name not in ("", ".", "..")
        and not any(ch in name for ch in ("/", "\\", "\0"))
    )


@dataclass
class Run:
    """One backup run folder and its manifest."""

    path: Path
    data: dict[str, Any] = field(default_factory=dict)
    broken: str | None = None  # why a backup that this one builds on cannot be used
    # While it is being made: what encrypts its files, and where they are until then.
    sealer: Any = field(default=None, repr=False, compare=False)
    work: Path | None = field(default=None, repr=False, compare=False)

    @property
    def run_id(self) -> str:
        return self.path.name.removesuffix(PARTIAL_SUFFIX)

    @property
    def workplace(self) -> Path:
        """Where the database programs write the files of a run that is being made."""
        return self.work or self.path

    @property
    def type(self) -> str:
        return self.data.get("type", "logical")

    @property
    def parent_id(self) -> str | None:
        """The backup that this one holds only the changes since. None: it is a full one."""
        parent = self.data.get("incremental_of")
        return str(parent) if parent else None

    @property
    def source_key(self) -> str:
        """host:port of the server this run came from."""
        text = str(self.data.get("source", ""))
        return text.rsplit("@", 1)[-1].rsplit("/", 1)[0]  # the host may be a socket folder

    @property
    def started_at(self) -> datetime:
        started = from_iso(self.data.get("started_at"))
        return started or parse_run_id(self.run_id)

    @property
    def finished_at(self) -> datetime | None:
        return from_iso(self.data.get("finished_at"))

    @property
    def status(self) -> str:
        """ok, failed, partial (unfinished) or unreadable (no usable manifest)."""
        if self.path.name.endswith(PARTIAL_SUFFIX):
            return "partial"
        return self.data.get("status", "unreadable")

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

    def quick_problems(self) -> list[str]:
        """Files that are gone or have the wrong size. Cheap: reads no file contents."""
        problems = []
        for entry in self.files:
            try:
                size = (self.path / entry["name"]).stat().st_size
            except OSError as exc:
                problems.append(f"{entry['name']}: {exc.strerror or 'cannot be read'}")
                continue
            if size != entry.get("size"):
                problems.append(
                    f"{entry['name']}: size is {size}, manifest says {entry.get('size')}"
                )
        return problems

    def save(self) -> None:
        write_json_atomic(self.path / MANIFEST, self.data)

    @classmethod
    def load(cls, path: Path) -> Run:
        if path.name.endswith(PARTIAL_SUFFIX) and not (path / MANIFEST).is_file():
            return cls(path=path)
        return cls(path=path, data=_read_manifest(path / MANIFEST))


def _read_manifest(path: Path) -> dict[str, Any]:
    """The manifest, or a stand-in that says why there is none.

    A damaged manifest does not mean damaged dumps, so such a run is "unreadable", not
    "failed": it is reported, and never deleted automatically.
    """

    def unreadable(why: str) -> dict[str, Any]:
        return {"status": "unreadable", "errors": [f"manifest.json {why}"]}

    try:
        data = json.loads(path.read_text())
        if not isinstance(data, dict) or not isinstance(data.get("files", []), list):
            return unreadable("has the wrong structure")
        if data.get("status") not in ("ok", "failed", "running"):
            return unreadable("has no usable status")
        if not all(isinstance(f, dict) and is_plain_name(f.get("name")) for f in data["files"]):
            return unreadable("has an unsafe file name")
        from_iso(data.get("started_at")), from_iso(data.get("finished_at"))
    except FileNotFoundError:
        return unreadable("is missing")
    except OSError as exc:
        return unreadable(f"cannot be read: {exc.strerror}")
    except (ValueError, TypeError, KeyError):
        return unreadable("is not valid")
    return data


def list_runs(
    storage: Path, include_partial: bool = False, source_key: str | None = None
) -> list[Run]:
    """All runs, oldest first. With source_key, only the runs of that server."""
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
    link_chains(runs)
    if source_key:  # an unreadable manifest cannot say where it came from, so it always shows
        runs = [r for r in runs if r.source_key in (source_key, "")]
    runs.sort(key=lambda r: r.run_id)
    return runs


def find_run(runs: list[Run], run_id: str | None, type: str | None = None) -> Run | None:
    """A run by id, or the newest good one (of a type) when run_id is None."""
    if run_id:
        return next((r for r in runs if r.run_id == run_id), None)
    good = [r for r in runs if is_good(r) and (type is None or r.type == type)]
    return good[-1] if good else None


def is_intact(run: Run) -> bool:
    """The job finished without errors and no later check found damage to its own files."""
    if not run.ok:
        return False
    verify = run.data.get("verify")
    return not (verify and not verify.get("ok"))


def is_good(run: Run) -> bool:
    """It can be restored: it is intact, and so is every backup that it builds on."""
    return is_intact(run) and not run.broken


def link_chains(runs: list[Run]) -> None:
    """Find out which incremental backups cannot be used, because of one they build on."""
    known = {(r.source_key, r.run_id): r for r in runs if r.status != "partial"}
    for run in sorted(runs, key=lambda r: r.run_id):  # so a parent comes before its children
        run.broken = None
        if not run.parent_id:
            continue
        parent = known.get((run.source_key, run.parent_id))
        if parent is None or parent.run_id >= run.run_id:
            run.broken = f"it needs backup {run.parent_id}, which is not there"
        elif not is_good(parent):
            run.broken = f"it needs backup {run.parent_id}, which is not good"


def ancestors(run: Run, runs: list[Run]) -> list[Run]:
    """The backups that this one builds on, the full one first. Leaves out what is missing."""
    known = {(r.source_key, r.run_id): r for r in runs}
    found: list[Run] = []
    while run.parent_id and run.parent_id < run.run_id:
        run = known.get((run.source_key, run.parent_id))
        if run is None:
            break
        found.insert(0, run)
    return found
