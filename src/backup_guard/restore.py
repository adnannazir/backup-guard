"""Real restores. They only ever create something new: a database that does not exist yet,
or a cluster in an empty folder. Nothing that is already there is changed or dropped."""

from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path
from typing import Any

from .config import RestoreTestConfig
from .crypto import NoKey
from .engine import DatabaseExists, engine_for
from .incremental import read_chain, unpack_any
from .manifest import Run, is_good
from .pgtools import Endpoint
from .physical import ArchiveError, point_tablespaces, tablespace_oid
from .physical_test import find_bin_dir
from .recovery import (
    Goal,
    Plan,
    config_lines,
    find_archive,
    install,
    make_plan,
    own_tablespaces,
    tablespace_problem,
)
from .restore_test import RestoreTestError, missing_tables, object_check, row_check
from .sealed import need_key_for
from .tools import ToolError, find_tool, run_tool
from .verify import file_problem
from .wal import WalError

log = logging.getLogger(__name__)


class RestoreError(Exception):
    """The restore could not be done, or finished with errors."""


def refuse_bad(run: Run, force: bool) -> None:
    """Before any work is done: refuse a backup that is not good, or that cannot be decrypted."""
    if run.path.is_dir():
        try:
            need_key_for(run)
        except NoKey as exc:
            raise RestoreError(str(exc)) from exc
    if is_good(run) or force:
        return
    verify = run.data.get("verify") or {}
    why = run.data.get("errors") or verify.get("problems") or [run.broken or run.status]
    raise RestoreError(f"backup {run.run_id} is not good ({why[0]}); use --force to try anyway")


def restore_logical(
    run: Run,
    database: str,
    server: Any,
    new_name: str,
    *,
    jobs: int = 1,
    keep_owners: bool = True,
    force: bool = False,
) -> list[str]:
    """Restore one database under a new name. Returns what was checked, for the user."""
    engine = engine_for(run.data.get("engine"))
    refuse_bad(run, force)
    if jobs > 1 and not engine.parallel_restore:
        raise RestoreError(f"--jobs works for PostgreSQL only; this is a {engine.title} backup")
    dumps = {f["database"]: f for f in run.files if f.get("kind") == "dump"}
    if database not in dumps:
        raise RestoreError(
            f"{database} is not in backup {run.run_id}; it holds: {', '.join(sorted(dumps))}"
        )
    entry = dumps[database]
    if (problem := file_problem(run, entry)) and not force:
        raise RestoreError(f"{problem}; use --force to try anyway")

    try:
        note = engine.create_database(server, new_name, entry.get("settings") or {})
    except DatabaseExists:
        raise RestoreError(
            f"database {new_name} already exists on {server.describe()}; choose another name "
            "with --as (nothing was changed)"
        ) from None
    lines = [f"created database {new_name}" + (f" ({note})" if note else "")]

    try:
        path = run.path / entry["name"]
        loaded = engine.load(server, new_name, path, entry, jobs=jobs, keep_owners=keep_owners)
    except ToolError as exc:
        raise RestoreError(
            f"{exc}\n{new_name} was left as it is, so you can look at it. {engine.restore_hint}"
        ) from exc

    if loaded.note:
        lines.append(loaded.note)
    tables = engine.tables(server, new_name)
    engine.analyze(server, new_name)
    if missing := missing_tables(entry, tables):
        raise RestoreError(f"not every table came back, {missing}")
    rules = RestoreTestConfig(target="unused")
    checks = [
        row_check(engine, server, new_name, entry, tables, rules),
        object_check(engine, server, new_name, entry, loaded.left_out),
    ]
    for check in (c for c in checks if c):
        if not check["ok"]:
            raise RestoreError(f"{check['name']}: {check['detail']}")
        lines.append(f"{check['name']}: {check['detail']}")
    return lines


def _program(run: Run, bin_dir: Path | None) -> Path:
    major = int(run.data.get("server_major") or 0)
    try:
        return find_bin_dir(major, bin_dir) / "pg_waldump"
    except RestoreTestError as exc:
        raise RestoreError(f"{exc}; give their folder with --bin-dir") from exc


def plan_recovery(
    run: Run,
    data_dir: Path,
    goal: Goal,
    *,
    wal_dir: Path | None = None,
    bin_dir: Path | None = None,
    covered_until: datetime | None = None,
) -> Plan:
    """Find out how to get to the goal, before anything is written to the data directory."""
    if run.type != "physical":
        raise RestoreError(f"backup {run.run_id} is a logical one; recovery needs a physical one")
    program = _program(run, bin_dir)
    work = data_dir.resolve()
    while not work.is_dir():  # where the new cluster will be, there must be space
        work = work.parent
    try:
        plan = make_plan(run, find_archive(run, wal_dir), goal, program, work, covered_until)
        if problem := tablespace_problem(plan.tablespaces):
            raise RestoreError(problem)
    except (WalError, ToolError, OSError) as exc:
        raise RestoreError(str(exc)) from exc
    return plan


def _created_meanwhile(run: Run, data_dir: Path, bin_dir: Path | None) -> list[str]:
    try:
        program = _program(run, bin_dir)
    except RestoreError:
        return ["not checked: whether a tablespace was created while the backup was made"]
    if problem := tablespace_problem(own_tablespaces(run, data_dir, program)):
        raise ArchiveError(problem)
    return []


def restore_cluster(
    run: Run,
    data_dir: Path,
    tablespaces: dict[str, Path],
    *,
    force: bool = False,
    plan: Plan | None = None,
    bin_dir: Path | None = None,
    work_dir: Path | None = None,
) -> list[str]:
    """Unpack a physical backup into an empty folder, ready to be started.

    An incremental one is put together first, from pieces in `work_dir`.
    With a plan, PostgreSQL goes on to the chosen moment when it starts.
    """
    refuse_bad(run, force)
    if run.type != "physical":
        raise RestoreError(f"backup {run.run_id} is a logical one; use `backup-guard restore`")
    oids = sorted(tablespace_oid(e) for e in run.files if e.get("kind") == "tablespace")
    if set(oids) != set(tablespaces):
        raise RestoreError(
            f"this cluster has tablespaces {', '.join(oids) or '(none)'}; give a new empty folder "
            "for each with --tablespace OID=FOLDER"
        )
    try:
        files = unpack_any(run, data_dir, tablespaces, bin_dir=bin_dir, work_dir=work_dir)
        lines = [f"unpacked {files} files, all matching backup_manifest"]
        if run.parent_id:
            names = ", ".join(r.run_id for r in read_chain(run))
            lines = [f"put {files} files together from {names}, all matching backup_manifest"]
        try:
            find_tool("pg_verifybackup")
        except ToolError:
            lines.append("pg_verifybackup is not on PATH, so the WAL was not parsed")
        else:
            run_tool(["pg_verifybackup", str(data_dir)], Endpoint(conninfo=""))
            lines.append("pg_verifybackup: files and WAL are good")
        lines += _created_meanwhile(run, data_dir, bin_dir)
        point_tablespaces(data_dir, tablespaces)
        if plan:
            install(plan, data_dir)
            with (data_dir / "postgresql.auto.conf").open("a") as conf:
                conf.write("\n# Recovery to a chosen moment, by backup-guard restore-cluster\n")
                conf.write(config_lines(plan.settings))
    except (ArchiveError, ToolError, WalError, OSError) as exc:
        raise RestoreError(f"{exc}\n{data_dir} is not usable; empty it before you retry") from exc
    return lines
