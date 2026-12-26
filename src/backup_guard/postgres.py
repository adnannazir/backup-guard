"""PostgreSQL: pg_dump in custom format, pg_dumpall for roles, pg_restore."""

from __future__ import annotations

import logging
import re
import shutil
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext
from datetime import timedelta
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from . import pgtools
from .config import Config, SourceConfig
from .crypto import NoKey, SealedReader, is_sealed, open_file
from .durations import human_duration, parse_duration
from .engine import DatabaseExists, Engine, Finding, Loaded, Row
from .pgtools import (
    Endpoint,
    archive_table_names,
    count_rows,
    database_settings,
    lift_limits,
    list_databases,
    list_tables,
    object_counts,
    server_identity,
    server_info,
    tool_major_version,
)
from .sealed import plain_copy
from .secrets import mask
from .tools import ToolError, run_tool

log = logging.getLogger(__name__)

GLOBALS_END = b"PostgreSQL database cluster dump complete"

# pg_dump options that leave something out on purpose, so a restore cannot match the source.
_LEAVES_OUT_LONG = (
    "--table --exclude --schema --extension --filter --no-unlogged --no-blobs --no-large-objects"
).split()
_LEAVES_OUT_SHORT = ("-t", "-T", "-n", "-N", "-e", "-B")


def leaves_something_out(pg_dump_args: list[str]) -> bool:
    return any(
        arg.startswith(tuple(_LEAVES_OUT_LONG) if arg.startswith("--") else _LEAVES_OUT_SHORT)
        for arg in pg_dump_args
    )


def _describe_source(conn, cfg: Config, snapshot: bool) -> dict:
    """What a restore of this database must bring back."""
    limit = cfg.backup.count_rows_max if snapshot else 0
    tables = list_tables(conn)
    rows: dict[str, int] = {}
    exact: list[str] = []
    for table in tables:
        if limit > 0 and table.estimate <= limit:
            rows[table.name] = count_rows(conn, table.name)
            exact.append(table.name)
        else:
            rows[table.name] = table.estimate
    info = {"tables": len(tables), "table_rows": rows, "exact_counts": exact}
    if not leaves_something_out(cfg.backup.pg_dump_args):
        info["objects"] = object_counts(conn)
    info["settings"] = database_settings(conn)
    info["_tables"] = tables
    return info


def _compare_with_archive(info: dict, out: Path, cfg: Config) -> None:
    """Every table must be in the dump, unless the user's own pg_dump_args left it out."""
    toc = run_tool(["pg_restore", "--list", str(out)], Endpoint(conninfo=""))
    in_dump = archive_table_names(toc)
    absent = [
        t.name
        for t in info.pop("_tables")
        if " ".join(f"{t.schema} {t.table}".splitlines()) not in in_dump
    ]
    if not absent:
        return
    if "objects" in info:
        listed = ", ".join(absent[:5]) + (" ..." if len(absent) > 5 else "")
        raise ToolError(f"pg_dump left out {len(absent)} table(s): {listed}")
    log.info("  %d table(s) left out by pg_dump_args", len(absent))
    info["excluded_tables"] = absent
    for name in absent:
        info["table_rows"].pop(name)
    info["exact_counts"] = [n for n in info["exact_counts"] if n in info["table_rows"]]
    info["tables"] = len(info["table_rows"])


def create_database(server: Endpoint, name: str, settings: dict[str, str]) -> str:
    """Create an empty database with the encoding and locale of the original.

    Returns a note when the original locale is not available here, "" otherwise.
    """
    base = sql.SQL("create database {} template template0").format(sql.Identifier(name))
    if not settings:
        attempts = [(base, "")]
    else:
        encoding = sql.SQL(" encoding {}").format(settings["encoding"])
        same = base + encoding
        for option in ("collate", "ctype"):
            if settings.get(option):
                same += sql.SQL(f" lc_{option} {{}}").format(settings[option])
        provider = settings.get("provider", "libc")
        if provider != "libc" and settings.get("locale"):
            same += sql.SQL(f" locale_provider {provider} {provider}_locale {{}}").format(
                settings["locale"]
            )
        plain = base + encoding + sql.SQL(" lc_collate 'C' lc_ctype 'C'")
        locale = settings.get("locale") or settings.get("collate")
        note = f"locale {locale} not available here, using C"
        attempts = [(same, ""), (plain, note)]
    with server.connect() as conn:
        for number, (statement, note) in enumerate(attempts, 1):
            try:
                conn.execute(statement)
                return note
            except psycopg.errors.DuplicateDatabase as exc:
                raise DatabaseExists(name) from exc
            except psycopg.Error:
                if number == len(attempts):
                    raise
    return ""


# pg_restore 17 and newer sets this parameter on every server, and older ones refuse it.
_HARMLESS = 'unrecognized configuration parameter "transaction_timeout"'


def _only_harmless(stderr: str) -> bool:
    """True when that setting is all that pg_restore complained about."""
    errors = [line for line in stderr.splitlines() if line.startswith("pg_restore: error:")]
    # Parallel workers print the error as well, but only the first process counts it.
    counted = re.search(r"errors ignored on restore: (\d+)", stderr)
    return (
        bool(counted and errors)
        and all(_HARMLESS in line for line in errors)
        and int(counted[1]) <= len(errors)
    )


def read_dump(args: list[str], path: Path, endpoint: Endpoint, timeout: float | None = None) -> str:
    """Run pg_restore on a dump. An encrypted one reaches it through a pipe, not through a file."""
    if not is_sealed(path):
        return run_tool(["pg_restore", *args, str(path)], endpoint, timeout=timeout)
    with SealedReader(path) as reader:
        try:
            return run_tool(["pg_restore", *args], endpoint, timeout=timeout, stdin=reader)
        except ToolError as exc:
            raise reader.complaint() or exc from None


def restore_dump(
    path: Path, into: Endpoint, timeout: float | None, options: tuple[str, ...] = ()
) -> None:
    try:
        read_dump([*options, "-d", into.conninfo], path, into, timeout)
    except ToolError as exc:
        if not _only_harmless(exc.stderr):
            raise
        log.info("  pg_restore is newer than the server; ignored its transaction_timeout setting")


class Postgres(Engine):
    name = "postgresql"
    title = "PostgreSQL"
    load_tool = "pg_restore"
    object_label = "indexes, constraints, code"
    oldest_scratch = (13,)
    parallel_restore = True
    restore_hint = "Missing roles are the usual reason: run globals.sql first, or use --no-owner"

    def source(self, source: SourceConfig) -> Endpoint:
        return pgtools.source_endpoint(source)

    def target(self, text: str, password_env: str | None = None) -> Endpoint:
        return pgtools.target_endpoint(text, password_env)

    def version(self, server: Endpoint) -> tuple[tuple[int, ...], str]:
        major, text = server_info(server)
        return (major,), text

    def identity(self, server: Endpoint) -> tuple[str, str]:
        return server_identity(server)

    def check_client(self, server_version: tuple[int, ...]) -> int:
        client, major = tool_major_version("pg_dump"), server_version[0]
        if client < major:
            raise ToolError(
                f"pg_dump {client} cannot back up a PostgreSQL {major} server; "
                f"use client tools version {major} or newer"
            )
        return client

    def databases(self, server: Endpoint, exclude: list[str]) -> list[str]:
        return list_databases(server, exclude)

    def dump_suffix(self, cfg: Config) -> str:
        return ".dump"

    def dump_globals(self, server: Endpoint, out: Path, cfg: Config) -> None:
        args = ["pg_dumpall", "--globals-only", "-d", server.conninfo, "-f", str(out)]
        if not cfg.backup.include_role_passwords:
            args.append("--no-role-passwords")  # lets a non-superuser back up roles
        run_tool(args, server, timeout=parse_duration(cfg.backup.timeout).total_seconds())

    def dump_database(
        self, server: Endpoint, database: str, out: Path, cfg: Config
    ) -> dict[str, Any]:
        target = server.for_db(database)
        lock_ms = int(parse_duration(cfg.backup.lock_timeout).total_seconds() * 1000)
        args = [
            "pg_dump",
            "--format=custom",
            f"--compress={cfg.backup.compress}",
            f"--lock-wait-timeout={lock_ms}",
            "-d",
            target.conninfo,
            "-f",
            str(out),
            *cfg.backup.pg_dump_args,
        ]
        # Hold one read-only snapshot open: count rows in it, and have pg_dump use the
        # same snapshot, so the counts describe exactly the data inside the dump.
        conn = target.connect()
        try:
            lift_limits(conn)
            conn.execute(f"set lock_timeout = {lock_ms}")
            conn.execute("begin isolation level repeatable read, read only")
            try:
                snapshot = conn.execute("select pg_export_snapshot()").fetchone()[0]
                args.append(f"--snapshot={snapshot}")
            except Exception as exc:  # some managed services don't allow it
                log.warning(
                    "  %s: cannot export snapshot (%s); row counts are estimates", database, exc
                )
                conn.execute("rollback")
                snapshot = None
            info = _describe_source(conn, cfg, snapshot=bool(snapshot))
            run_tool(args, target, timeout=parse_duration(cfg.backup.timeout).total_seconds())
        finally:
            conn.close()  # never raises, so losing this connection cannot spoil a good dump
        _compare_with_archive(info, out, cfg)
        return info

    def dump_problem(self, path: Path, entry: dict[str, Any]) -> str | None:
        try:
            # needs no server
            toc = read_dump(["--list"], path, Endpoint(conninfo=""))
        except NoKey:
            raise
        except ToolError as exc:
            return f"pg_restore cannot read it: {exc}"
        if entry.get("tables") and not archive_table_names(toc):
            return "dump contains no table data"
        return None

    def globals_problem(self, path: Path) -> str | None:
        with open_file(path) as fh:
            return None if GLOBALS_END in fh.read()[-400:] else "is not complete"

    def create_database(self, server: Endpoint, name: str, settings: dict[str, str]) -> str:
        try:
            return create_database(server, name, settings)
        except psycopg.Error as exc:
            raise ToolError(f"cannot create {name}: {mask(str(exc)).strip()}") from exc

    def drop_database(self, server: Endpoint, name: str) -> None:
        with server.connect() as conn:
            conn.execute(
                sql.SQL("drop database if exists {} with (force)").format(sql.Identifier(name))
            )

    def load(
        self,
        server: Endpoint,
        name: str,
        path: Path,
        entry: dict[str, Any],
        *,
        timeout: float | None = None,
        jobs: int = 1,
        keep_owners: bool = True,
        scratch: bool = False,
    ) -> Loaded:
        options = [f"--jobs={jobs}"] if jobs > 1 else []
        if not keep_owners:
            options += ["--no-owner", "--no-acl"]
        with plain_copy(path) if jobs > 1 else nullcontext(path) as dump:
            restore_dump(dump, server.for_db(name), timeout, tuple(options))
        return Loaded()

    def tables(self, server: Endpoint, name: str) -> set[str]:
        with server.for_db(name).connect() as conn:
            return {t.name for t in list_tables(conn)}

    @contextmanager
    def row_counter(self, server: Endpoint, name: str) -> Iterator[Callable[[str], int]]:
        with server.for_db(name).connect() as conn:
            lift_limits(conn)
            yield lambda table: count_rows(conn, table)

    def objects(self, server: Endpoint, name: str) -> dict[str, int]:
        with server.for_db(name).connect() as conn:
            return object_counts(conn)

    def fetch_one(self, server: Endpoint, name: str, sql: str) -> Row | None:
        with server.for_db(name).connect() as conn:
            return conn.execute(sql).fetchone()

    def analyze(self, server: Endpoint, name: str) -> None:
        with server.for_db(name).connect() as conn:
            conn.execute("analyze")

    def tool_findings(self, cfg: Config) -> list[Finding]:
        tools = ["pg_restore"]
        if cfg.logical:
            tools += ["pg_dump", "pg_dumpall"]
        if cfg.physical:
            tools += ["pg_basebackup"]
        if cfg.wal:
            tools += ["pg_receivewal"]
        return [
            (True, f"{tool} {tool_major_version(tool)} found")
            if shutil.which(tool)
            else (False, f"{tool} not found on PATH")
            for tool in tools
        ]

    def source_findings(self, cfg: Config) -> list[Finding]:
        # Not at the top: they need this module themselves.
        from .physical_test import check_can_run, find_bin_dir
        from .restore_test import RestoreTestError

        source = self.source(cfg.source)
        try:
            major, version = server_info(source)
        except Exception as exc:
            return [(False, f"cannot connect to source: {mask(str(exc)).strip()}")]
        found: list[Finding] = [(True, f"source {source.describe()} is PostgreSQL {version}")]
        if shutil.which("pg_dump") and tool_major_version("pg_dump") < major:
            found.append((False, f"pg_dump is older than the server ({major}); backups will fail"))
        with source.connect() as conn:
            is_super, replicates, reads_all = conn.execute(
                "select rolsuper, rolreplication,"
                " case when current_setting('server_version_num')::int >= 140000"
                " then pg_has_role(oid, 'pg_read_all_data', 'usage') else true end"
                " from pg_roles where rolname = current_user"
            ).fetchone()
            senders = int(conn.execute("show max_wal_senders").fetchone()[0])
        if cfg.logical and not (is_super or reads_all):
            text = (
                f"{cfg.source.user} is not a member of pg_read_all_data; it may not see every table"
            )
            found.append((False, text))
        if cfg.physical:
            if not (is_super or replicates):
                found.append(
                    (False, f"physical backups need: ALTER ROLE {cfg.source.user} REPLICATION")
                )
            elif senders < 2:
                found.append((False, "physical backups need max_wal_senders of 2 or more"))
            else:
                found.append((True, "the backup user may copy the whole cluster"))
            if cfg.physical.full_every:
                found += self._summary_findings(cfg, source, major)
            if cfg.physical.restore_test.enabled:
                try:
                    check_can_run()
                    where = find_bin_dir(major, cfg.physical.restore_test.bin_dir)
                    found.append((True, f"PostgreSQL {major} server programs for tests: {where}"))
                except (RestoreTestError, ToolError) as exc:
                    found.append((False, f"physical restore test: {exc}"))
        if cfg.wal:
            found += self._wal_findings(cfg, source, major)
        return found

    @staticmethod
    def _summary_findings(cfg: Config, source: Endpoint, major: int) -> list[Finding]:
        from .incremental import OLDEST, find_combiner, summaries_problem

        with source.connect() as conn:
            settings = dict(
                conn.execute(
                    "select name, setting from pg_settings"
                    " where name in ('summarize_wal', 'wal_summary_keep_time')"
                ).fetchall()
            )
        if major < OLDEST:
            problem = summaries_problem(major, None)
            return [(True, f"{problem}, so every physical backup will be a full one")]
        found: list[Finding] = []
        if summaries_problem(major, settings.get("summarize_wal")):
            text = "every physical backup will be a full one until you run on the server: "
            sql = "ALTER SYSTEM SET summarize_wal = on; SELECT pg_reload_conf();"
            found.append((False, text + sql))
        else:
            found.append((True, "the server keeps track of what changes (summarize_wal)"))
        keep = timedelta(minutes=int(settings.get("wal_summary_keep_time") or 0))
        if keep and keep <= parse_duration(cfg.physical.every):
            after = human_duration(keep.total_seconds())
            text = f"the server forgets what has changed after {after}"
            found.append((False, f"{text}; raise wal_summary_keep_time above physical.every"))
        try:
            find_combiner(major, cfg.physical.restore_test.bin_dir)
        except ToolError as exc:
            found.append((False, str(exc)))
        return found

    @staticmethod
    def _wal_findings(cfg: Config, source: Endpoint, major: int) -> list[Finding]:
        found: list[Finding] = []
        if shutil.which("pg_receivewal") and tool_major_version("pg_receivewal") < major:
            found.append((False, f"pg_receivewal is older than the server ({major})"))
        with source.connect() as conn:
            slots, used, limit, slot, active = conn.execute(
                "select current_setting('max_replication_slots')::int,"
                " (select count(*) from pg_replication_slots),"
                " current_setting('max_slot_wal_keep_size'), max(slot_type), bool_or(active)"
                " from (select 1) one left join pg_replication_slots on slot_name = %s",
                (cfg.wal.slot,),
            ).fetchone()
        if slot is None and used >= slots:
            found.append((False, f"all {slots} replication slots are in use; one more is needed"))
        elif slot not in (None, "physical"):
            found.append((False, f"slot {cfg.wal.slot} is a logical one; set physical.wal.slot"))
        elif active:
            found.append((True, f"WAL is being received through slot {cfg.wal.slot}"))
        elif slot:
            text = f"nobody receives WAL from slot {cfg.wal.slot}, and it fills the server's disk"
            found.append((False, f"{text}; run `backup-guard receive-wal` or `schedule`"))
        else:
            text = (
                f"slot {cfg.wal.slot} will be created by `backup-guard receive-wal` or `schedule`"
            )
            found.append((True, text))
        if limit == "-1":
            found.append(
                (
                    True,
                    "max_slot_wal_keep_size is not set: while backup-guard is down, WAL can fill "
                    "the server's disk (consider a limit)",
                )
            )
        return found
