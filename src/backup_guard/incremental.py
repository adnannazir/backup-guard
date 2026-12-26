"""Incremental physical backups of PostgreSQL 17 or newer: only what has changed since the last one.

PostgreSQL does the work. With `summarize_wal = on`, the server writes down which blocks change,
and `pg_basebackup --incremental` copies those only. `pg_combinebackup` puts such a backup and
the ones it builds on together again: the chain, from the last full backup on.

A chain is as good as its weakest link, so a new one begins with a full backup:

* when the last full backup is older than `physical.full_every`;
* when something is wrong with the last backup or with one it builds on: damage, a failed restore
  test, a failed recovery test;
* when the server cannot say what has changed. That is not an error: a full backup is always right.
"""

from __future__ import annotations

import logging
import re
import shutil
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from .config import Config
from .durations import human_duration, human_size, parse_duration
from .manifest import Run, ancestors, is_good, list_runs, load_state, parse_run_id
from .pgtools import Endpoint, tool_major_version
from .physical import MANIFEST_FILE, ArchiveError, tablespace_oid, unpack_cluster
from .retention import restore_failed
from .tools import ToolError, run_tool
from .wal import MOMENT_TEST

log = logging.getLogger(__name__)

OLDEST = 17  # the first version with incremental backups
_LINKS = 18  # the first one whose pg_combinebackup can link files instead of copying them
_COMBINE = "pg_combinebackup"
_PIECES = ".backup-guard-pieces-"

# What the server answers when it cannot make an incremental backup, and may well make a full one:
# the summaries do not reach back far enough, or the last backup is of another timeline.
_REFUSED = re.compile(r"could not (?:initiate base backup|upload manifest)|WAL summar", re.I)


# ----------------------------------------------------------------------------- taking one


@dataclass(frozen=True)
class Basis:
    """What the next physical backup builds on."""

    parent: Run | None = None
    why_full: str | None = None  # None as well when nobody asked for incremental backups

    @property
    def manifest(self) -> Path | None:
        return self.parent.path / MANIFEST_FILE if self.parent else None


def summaries_problem(major: int, setting: str | None) -> str | None:
    """Why this server cannot make incremental backups."""
    if major < OLDEST:
        return f"PostgreSQL {major} has no incremental backups, {OLDEST} and newer have"
    return None if setting == "on" else "summarize_wal is off on the server"


def choose_basis(cfg: Config, facts: dict, problem: str | None, now: datetime) -> Basis:
    """`facts` are those that go into the new manifest; `problem` is why the server cannot do it."""
    if not cfg.physical.full_every:
        return Basis()
    if problem:
        return Basis(why_full=problem)
    everything = list_runs(cfg.backup.storage, source_key=cfg.source.key)
    runs = [r for r in everything if r.type == "physical" and r.ok]
    if not runs:
        return Basis(why_full="there is none yet")
    last = runs[-1]
    if parse_run_id(last.run_id) > now:  # the order of a chain is the order of its dates
        return Basis(why_full=f"backup {last.run_id} is dated in the future")
    chain = [*ancestors(last, runs), last]
    # A little slack, so that a weekly full backup does not wait for the eighth day.
    age = now - chain[0].started_at
    if age >= parse_duration(cfg.physical.full_every) * 0.99 - timedelta(minutes=1):
        text = f"the last full one is {human_duration(age.total_seconds())} old"
        return Basis(why_full=text)
    if why := _unusable(cfg, chain, facts):
        return Basis(why_full=why)
    return Basis(parent=last)


def _unusable(cfg: Config, chain: list[Run], facts: dict) -> str | None:
    last = chain[-1]
    if not is_good(last):
        return f"backup {last.run_id} is not good"
    for run in chain:
        if run.quick_problems():
            return f"files of backup {run.run_id} are missing"
        if restore_failed(run):
            return f"the restore test of backup {run.run_id} failed"
        if "data_checksums" not in run.data:
            return f"backup {run.run_id} was made by a backup-guard before 0.8"
        # Pages that were copied without checksums stay without them, so the copy would be damaged.
        if run.data["data_checksums"] != facts["data_checksums"]:
            return "data checksums were turned on or off since the last one"
        for name in ("system_identifier", "server_major"):
            if run.data.get(name) != facts.get(name):
                return f"backup {run.run_id} is of another server or version"
    test = load_state(cfg.backup.storage, cfg.source.key, MOMENT_TEST) or {}
    if test and not test.get("ok") and test.get("run_id") in {r.run_id for r in chain}:
        return f"the recovery test of backup {test['run_id']} failed"
    return None


def was_refused(error: ToolError) -> str | None:
    """The server's own words, when a full backup is the way out."""
    text = str(error)
    if not _REFUSED.search(text):
        return None
    said = re.search(r"ERROR:\s*(.+)", text)
    return (said[1] if said else text).strip()[:300]


# ----------------------------------------------------------------------------- putting together


def read_chain(run: Run) -> list[Run]:
    """The full backup first, this one last. The others are in the same folder.

    A manifest can come from off-site storage, so nothing in it is trusted to be a run id.
    """
    chain = [run]
    while parent := chain[0].parent_id:
        try:
            before = parse_run_id(parent) < parse_run_id(chain[0].run_id)
        except ValueError:
            before = False
        if not before:
            raise ArchiveError(f"backup {chain[0].run_id} names no earlier backup to build on")
        path = run.path.parent / parent
        if not path.is_dir():
            raise ArchiveError(
                f"backup {run.run_id} holds only changes, and backup {parent}, which it builds on, "
                f"is not in {run.path.parent}"
            )
        chain.insert(0, Run.load(path))
        if chain[0].type != "physical" or not chain[0].files:
            raise ArchiveError(f"backup {parent}, which {run.run_id} builds on, cannot be used")
    return chain


def _bytes(run: Run) -> int:
    return int(run.data.get("cluster_bytes") or 0)


def room_needed(run: Run) -> int:
    """How much the unpacked cluster takes, at most, with what is needed on the way."""
    try:
        total = sum(_bytes(r) for r in read_chain(run))
    except ArchiveError:
        return _bytes(run)  # it will be said later, and better, what is wrong
    # The pieces, and what is made of them. New data came with some piece, so it is never more.
    return total * 2 if run.parent_id else total


def find_combiner(major: int, bin_dir: Path | None) -> str:
    """pg_combinebackup of exactly this version: any other refuses the files."""
    from .physical_test import program_folders

    others = []
    for folder in program_folders(major, bin_dir):
        path = folder / _COMBINE
        if path.is_file():
            if (found := tool_major_version(str(path))) == major:
                return str(path)
            others.append(f"{path} is of version {found}")
    where = str(bin_dir) if bin_dir else "the usual folders or on PATH"
    more = f" ({'; '.join(others)})" if others else ""
    raise ToolError(
        f"backup-guard needs {_COMBINE} of PostgreSQL {major} to put an incremental backup "
        f"together; not found in {where}{more}. It comes with the client programs"
    )


def unpack_any(
    run: Run,
    data_dir: Path,
    tablespaces: dict[str, Path],
    *,
    bin_dir: Path | None = None,
    work_dir: Path | None = None,
    sync: bool = True,
    timeout: float | None = None,
) -> int:
    """Like unpack_cluster, for a full or an incremental backup. Returns the number of files.

    The pieces of an incremental one are unpacked in `work_dir`, by default next to data_dir.
    """
    chain = read_chain(run)
    if len(chain) == 1:
        return unpack_cluster(run, data_dir, tablespaces)
    major = int(run.data.get("server_major") or 0)
    program = find_combiner(major, bin_dir)
    targets = (data_dir, *tablespaces.values())
    for folder in targets:
        folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        if any(folder.iterdir()):
            raise ArchiveError(f"{folder} is not empty")
    parent = work_dir or data_dir.resolve().parent
    parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    need, free = room_needed(run), shutil.disk_usage(parent).free
    if free < need:
        raise ArchiveError(
            f"putting {len(chain)} backups together needs about {human_size(need)} in {parent}, "
            f"{human_size(free)} is free; another folder for the pieces can be chosen"
        )
    pieces = Path(tempfile.mkdtemp(prefix=_PIECES, dir=parent))
    try:
        folders = []
        for number, piece in enumerate(chain):
            folder = pieces / str(number)
            oids = [tablespace_oid(e) for e in piece.files if e.get("kind") == "tablespace"]
            own = {oid: pieces / f"{number}-{oid}" for oid in oids}
            log.info("unpacking %s (%d of %d)", piece.run_id, number + 1, len(chain))
            # The WAL of the others is checked, but only that of the last one is needed.
            unpack_cluster(piece, folder, own, wal=piece is run)
            folders.append(folder)
        mapping = {own[oid].resolve(): tablespaces[oid] for oid in own}
        same_disk = len({f.stat().st_dev for f in (pieces, *targets)}) == 1
        run_tool(
            [
                program,
                *_mapping_options(mapping),
                *([] if sync else ["--no-sync"]),
                *(["--link"] if major >= _LINKS and same_disk else []),
                "--manifest-checksums=SHA256",
                f"--output={data_dir}",
                *map(str, folders),
            ],
            Endpoint(conninfo=""),
            timeout=timeout,
            expected="--link mode was used",  # the pieces are deleted now, so nothing is shared
        )
    finally:
        shutil.rmtree(pieces, ignore_errors=True)
    for folder in targets:
        folder.chmod(0o700)
    return int(run.data.get("cluster_files") or 0)


def _mapping_options(mapping: dict[Path, Path]) -> Sequence[str]:
    def quoted(path: Path) -> str:
        return str(path.resolve()).replace("=", "\\=")

    return [f"--tablespace-mapping={quoted(old)}={quoted(new)}" for old, new in mapping.items()]
