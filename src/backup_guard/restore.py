"""Real restores. They only ever create something new: a database that does not exist yet,
or a cluster in an empty folder. Nothing that is already there is changed or dropped."""

from __future__ import annotations

import logging
from pathlib import Path

import psycopg

from .config import RestoreTestConfig
from .manifest import Run, is_good
from .pgtools import Endpoint, PgToolError, find_tool, list_tables, run_tool
from .physical import ArchiveError, point_tablespaces, tablespace_oid, unpack_cluster
from .restore_test import _object_check, _row_checks, create_database, restore_dump
from .secrets import mask
from .verify import file_problem

log = logging.getLogger(__name__)


class RestoreError(Exception):
    """The restore could not be done, or finished with errors."""


def _refuse_bad(run: Run, force: bool) -> None:
    if is_good(run) or force:
        return
    verify = run.data.get("verify") or {}
    why = run.data.get("errors") or verify.get("problems") or [run.status]
    raise RestoreError(f"backup {run.run_id} is not good ({why[0]}); use --force to try anyway")


def restore_logical(
    run: Run,
    database: str,
    server: Endpoint,
    new_name: str,
    *,
    jobs: int = 1,
    keep_owners: bool = True,
    force: bool = False,
) -> list[str]:
    """Restore one database under a new name. Returns what was checked, for the user."""
    _refuse_bad(run, force)
    dumps = {f["database"]: f for f in run.files if f.get("kind") == "dump"}
    if database not in dumps:
        raise RestoreError(
            f"{database} is not in backup {run.run_id}; it holds: {', '.join(sorted(dumps))}"
        )
    entry = dumps[database]
    if (problem := file_problem(run, entry)) and not force:
        raise RestoreError(f"{problem}; use --force to try anyway")

    try:
        note = create_database(server, new_name, entry.get("settings") or {})
    except psycopg.errors.DuplicateDatabase:
        raise RestoreError(
            f"database {new_name} already exists on {server.describe()}; choose another name "
            "with --as (nothing was changed)"
        ) from None
    except psycopg.Error as exc:
        raise RestoreError(f"cannot create {new_name}: {mask(str(exc)).strip()}") from exc
    lines = [f"created database {new_name}" + (f" ({note}, using C)" if note else "")]

    restored = server.for_db(new_name)
    options = [f"--jobs={jobs}"]
    if not keep_owners:
        options += ["--no-owner", "--no-acl"]
    try:
        restore_dump(str(run.path / entry["name"]), restored, None, tuple(options))
    except PgToolError as exc:
        raise RestoreError(
            f"{exc}\n{new_name} was left as it is, so you can look at it. Missing roles are the "
            "usual reason: run globals.sql first, or use --no-owner"
        ) from exc

    with restored.connect() as conn:
        tables = {t.name for t in list_tables(conn)}
        conn.execute("analyze")
    if missing := sorted(set(entry.get("table_rows", {})) - tables):
        raise RestoreError(f"{len(missing)} table(s) did not come back: {', '.join(missing[:5])}")
    rules = RestoreTestConfig(target="host=unused")
    checks = [_row_checks(restored, entry, tables, rules), _object_check(restored, entry)]
    for check in (c for c in checks if c):
        if not check["ok"]:
            raise RestoreError(f"{check['name']}: {check['detail']}")
        lines.append(f"{check['name']}: {check['detail']}")
    return lines


def restore_cluster(
    run: Run, data_dir: Path, tablespaces: dict[str, Path], *, force: bool = False
) -> list[str]:
    """Unpack a physical backup into an empty folder, ready to be started."""
    _refuse_bad(run, force)
    if run.type != "physical":
        raise RestoreError(f"backup {run.run_id} is a logical one; use `backup-guard restore`")
    oids = sorted(tablespace_oid(e) for e in run.files if e.get("kind") == "tablespace")
    if set(oids) != set(tablespaces):
        raise RestoreError(
            f"this cluster has tablespaces {', '.join(oids) or '(none)'}; give a new empty folder "
            "for each with --tablespace OID=FOLDER"
        )
    try:
        files = unpack_cluster(run, data_dir, tablespaces)
        lines = [f"unpacked {files} files, all matching backup_manifest"]
        try:
            find_tool("pg_verifybackup")
        except PgToolError:
            lines.append("pg_verifybackup is not on PATH, so the WAL was not parsed")
        else:
            run_tool(["pg_verifybackup", str(data_dir)], Endpoint(conninfo=""))
            lines.append("pg_verifybackup: files and WAL are good")
        point_tablespaces(data_dir, tablespaces)
    except (ArchiveError, PgToolError, OSError) as exc:
        raise RestoreError(f"{exc}\n{data_dir} is not usable; empty it before you retry") from exc
    return lines
