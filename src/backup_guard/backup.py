"""Logical backups: one dump for each database, and one file with the users and their rights."""

from __future__ import annotations

import logging
import os
import shutil
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from . import __version__
from .config import Config, ConfigError
from .crypto import CryptoError
from .durations import human_size
from .engine import engine_for
from .manifest import (
    PARTIAL_SUFFIX,
    SCHEMA_VERSION,
    Run,
    find_run,
    fsync_path,
    iso,
    list_runs,
    new_run_id,
    sha256_file,
    utcnow,
)
from .sealed import forget_plain, sealer_for, settle, work_folder
from .secrets import mask
from .tools import ToolError

log = logging.getLogger(__name__)


class BackupError(Exception):
    """The run could not start (no space, no connection, wrong client version)."""


def dump_filenames(databases: list[str], suffix: str = ".dump") -> dict[str, str]:
    """A file name for every database. Names that would become the same get a number."""
    names: dict[str, str] = {}
    for db in databases:
        base = "".join(ch if ch.isalnum() or ch in "-_." else "_" for ch in db)[:100] or "db"
        name, number = f"{base}{suffix}", 2
        while name.lower() in (taken.lower() for taken in names.values()):
            name, number = f"{base}~{number}{suffix}", number + 1
        names[db] = name
    return names


def check_free_space(storage: Path, min_free_gb: float) -> float:
    free_gb = shutil.disk_usage(storage).free / 1024**3
    if free_gb < min_free_gb:
        raise BackupError(
            f"only {free_gb:.1f} GB free in {storage}, need at least {min_free_gb:g} GB"
        )
    return free_gb


def prepare_storage(cfg: Config) -> None:
    mount = cfg.backup.require_mount
    if mount and not os.path.ismount(mount):
        raise BackupError(f"{mount} is not mounted; nothing was written")
    cfg.backup.storage.mkdir(mode=0o700, parents=True, exist_ok=True)


def _room_like(previous: Run | None, twice: bool) -> float:
    """What a backup like this one takes, also while its largest file is there `twice`."""
    if previous is None:
        return 0
    sizes = [int(f.get("size", 0)) for f in previous.files]
    return (sum(sizes) + max(sizes, default=0) * twice) * 1.1


def start_run(cfg: Config, kind: str, details: dict) -> Run:
    """Create the .partial folder of a new run. The caller holds the storage lock."""
    storage = cfg.backup.storage
    try:
        sealer = sealer_for(cfg)
    except (CryptoError, ConfigError) as exc:
        raise BackupError(f"encryption: {exc}") from exc
    if sealer:
        for run in list_runs(storage, include_partial=True):
            if run.status == "partial":
                forget_plain(run)
    previous = find_run(list_runs(storage, source_key=cfg.source.key), None, kind)
    need = _room_like(previous, sealer is not None and sealer.work_dir is None)
    if previous and shutil.disk_usage(storage).free < need:
        log.warning(
            "the last %s backup took %s and less than that is free",
            kind,
            human_size(previous.size_bytes),
        )
    started = utcnow()
    run_id = new_run_id(started)
    # Run ids have one-second resolution; wait for a free one if runs come back to back.
    while (storage / run_id).exists() or (storage / f"{run_id}{PARTIAL_SUFFIX}").exists():
        time.sleep(0.2)
        started = utcnow()
        run_id = new_run_id(started)
    partial = storage / f"{run_id}{PARTIAL_SUFFIX}"
    partial.mkdir(mode=0o700)
    run = Run(
        path=partial,
        data={
            "schema": SCHEMA_VERSION,
            "tool_version": __version__,
            "run_id": run_id,
            "type": kind,
            "started_at": iso(started),
            "finished_at": None,
            "status": "running",
            **details,
            "files": [],
            "errors": [],
        },
        sealer=sealer,
    )
    try:
        run.work = work_folder(sealer, run_id)
        run.save()
    except BaseException:
        abandon_run(run)
        raise
    return run


def finish_run(run: Run) -> None:
    """Record the result and give the folder its final name, all of it safely on disk."""
    _leave_workplace(run)
    finished = utcnow()
    run.data["finished_at"] = iso(finished)
    run.data["duration_s"] = round((finished - run.started_at).total_seconds(), 1)
    run.data["status"] = "ok" if not run.data["errors"] else "failed"
    run.save()
    fsync_path(run.path)
    final = run.path.with_name(run.run_id)
    run.path.rename(final)
    run.path = final
    fsync_path(final.parent)
    log.info(
        "backup %s finished: %s, %d file(s), %d error(s)",
        run.run_id,
        run.data["status"],
        len(run.files),
        len(run.data["errors"]),
    )


def _leave_workplace(run: Run) -> None:
    if run.work:
        shutil.rmtree(run.work, ignore_errors=True)
        run.work = None


def abandon_run(run: Run) -> None:
    """Remove the files of a run that crashed, so they don't fill the disk."""
    _leave_workplace(run)
    if run.path.name.endswith(PARTIAL_SUFFIX):
        shutil.rmtree(run.path, ignore_errors=True)


def record_file(
    run: Run, path: Path, kind: str, database: str | None, seconds: float, **extra
) -> None:
    """Take a file that a program has finished into the run, and encrypt it if configured."""
    path.chmod(0o600)
    secret = run.sealer and kind != "backup_manifest"
    if not secret:
        fsync_path(path)
    entry = {
        "name": path.name,
        "kind": kind,
        "database": database,
        "size": path.stat().st_size,
        "sha256": None if secret else sha256_file(path),
        "duration_s": round(seconds, 1),
    }
    entry.update(extra)
    settle(run, path, entry)
    run.data["files"].append(entry)
    run.save()


def run_backup(cfg: Config) -> Run:
    prepare_storage(cfg)
    check_free_space(cfg.backup.storage, cfg.backup.min_free_space_gb)

    engine = engine_for(cfg.source.engine)
    source = engine.source(cfg.source)
    try:
        version, version_text = engine.version(source)
    except Exception as exc:
        raise BackupError(f"cannot connect to {source.describe()}: {mask(str(exc))}") from exc
    try:
        client = engine.check_client(version)
        facts = engine.begin_run(source, cfg)
        if cfg.source.databases == "all":
            databases = engine.databases(source, cfg.source.exclude)
        else:
            databases = list(dict.fromkeys(cfg.source.databases))
    except ToolError as exc:
        raise BackupError(str(exc)) from exc
    if not databases:
        raise BackupError("no databases to back up")

    run = start_run(
        cfg,
        "logical",
        {
            "engine": engine.name,
            "source": source.describe(),
            "server_version": version_text,
            "client_version": client,
            "databases": databases,
            **facts,
        },
    )
    log.info("backup %s: %d database(s) from %s", run.run_id, len(databases), source.describe())
    try:
        if cfg.backup.include_globals:
            out = run.workplace / "globals.sql"
            _write(
                run,
                out,
                "globals",
                None,
                lambda path: engine.dump_globals(source, path, cfg),
                lambda path, info: engine.globals_problem(path),
            )
        for db, filename in dump_filenames(databases, engine.dump_suffix(cfg)).items():
            _write(
                run,
                run.workplace / filename,
                "dump",
                db,
                lambda path, db=db: engine.dump_database(source, db, path, cfg),
                engine.dump_problem,
            )
        finish_run(run)
    except BaseException:
        abandon_run(run)
        raise
    return run


def _write(
    run: Run,
    out: Path,
    kind: str,
    database: str | None,
    dump: Callable[[Path], dict[str, Any] | None],
    look: Callable[[Path, dict[str, Any]], str | None],
) -> None:
    """Make one file of the run. What goes wrong is written down, and the others still get made."""
    name = database or kind
    t0 = time.monotonic()
    try:
        info = dump(out) or {}
        # Without the secret key, this is the last moment to find out what is in it.
        if run.sealer and not run.sealer.readable and (problem := look(out, info)):
            raise ToolError(problem)
        record_file(run, out, kind, database, time.monotonic() - t0, **info)
        log.info("  %s: %s", name, out.name)
    except Exception as exc:  # ToolError, errors of the database driver, disk full
        message = mask(str(exc)).strip()
        log.error("  %s: %s", name, message)
        run.data["errors"].append(f"{name}: {message}")
        out.unlink(missing_ok=True)
        run.save()
