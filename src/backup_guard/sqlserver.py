"""Microsoft SQL Server: its own BACKUP DATABASE, restored with RESTORE DATABASE.

The server writes the file itself, into a folder that backup-guard sees too (see shared.py). It
always makes a copy-only backup with checksums, which leaves the backups and log backups of
others alone. After a restore for a test, DBCC CHECKDB reads every page of the copy.
"""

from __future__ import annotations

import hashlib
import logging
import re
import secrets as random_secrets
import time
import zlib
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import Config, SourceConfig
from .crypto import open_unpacked
from .durations import parse_duration
from .engine import DatabaseExists, Engine, Finding, Loaded, Row
from .secrets import mask
from .shared import PIECE, PREFIX, SharedFolder
from .sqlservertools import (
    Connection,
    Endpoint,
    ServerFailed,
    driver_version,
    quote,
    source_endpoint,
    target_endpoint,
    text,
)
from .tools import ToolError

log = logging.getLogger(__name__)

LOGINS_END = "-- backup-guard: all logins written"
_SYSTEM = ("master", "model", "msdb", "tempdb")
_MAGIC = (b"TAPE", b"MSSQLBAK")  # a plain backup, and a compressed one
_SMALLEST = 64 * 1024
_NAMES = {13: "2016", 14: "2017", 15: "2019", 16: "2022", 17: "2025"}
_BUSY = 3023  # another backup of the same database is running
_EXPRESS = 4
_CLOUD = (5, 6, 8, 9, 11, 12)  # Azure SQL Database, Managed Instance, Edge, Synapse, Fabric

# What a table looked like at one moment. When none of it has changed after the backup, and
# nobody was in the middle of a change before it, the rows are those in the backup.
_TABLES = """
    select s.name, t.name, t.object_id, t.is_memory_optimized,
           coalesce(p.row_count, 0), coalesce(p.pieces, 0), coalesce(u.user_updates, 0),
           case when l.resource_associated_entity_id is null then 0 else 1 end
    from sys.tables t
    join sys.schemas s on s.schema_id = t.schema_id
    left join (select object_id, sum(row_count) as row_count,
                      checksum_agg(binary_checksum(partition_id)) as pieces
               from sys.dm_db_partition_stats where index_id in (0, 1) group by object_id) p
      on p.object_id = t.object_id
    left join (select object_id, sum(user_updates) as user_updates
               from sys.dm_db_index_usage_stats where database_id = db_id() group by object_id) u
      on u.object_id = t.object_id
    left join (select distinct resource_associated_entity_id from sys.dm_tran_locks
               where resource_type = 'OBJECT' and resource_database_id = db_id()
                 and request_mode in ('IX', 'X', 'SIX', 'BU', 'UIX', 'Sch-M')) l
      on l.resource_associated_entity_id = t.object_id
    where t.is_ms_shipped = 0 and t.is_external = 0
"""
_OBJECTS = """
    select lower(replace(replace(type_desc, 'USER_TABLE', 'TABLE'), '_', ' ')), count(*)
    from sys.objects where is_ms_shipped = 0 and type not in ('IT', 'SQ', 'ST') group by type_desc
    union all
    select 'index', count(*) from sys.indexes i join sys.objects o on o.object_id = i.object_id
    where o.is_ms_shipped = 0 and o.type in ('U', 'V') and i.index_id > 0
      and i.is_hypothetical = 0
    union all select 'user or role', count(*) from sys.database_principals
    union all select 'schema', count(*) from sys.schemas
    union all select 'type', count(*) from sys.types where is_user_defined = 1
    union all select 'database trigger', count(*) from sys.triggers where parent_class = 0
"""


@dataclass(frozen=True)
class TableState:
    rows: int
    pieces: int
    updates: int
    busy: bool
    can_be_exact: bool


def _mark(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()[:16]


def _listed(items: list[str], limit: int = 5) -> str:
    return ", ".join(items[:limit]) + (" ..." if len(items) > limit else "")


def table_states(conn: Connection) -> dict[str, TableState]:
    return {
        f"{schema}.{name}": TableState(int(rows), pieces, int(updates), bool(busy), not in_memory)
        for schema, name, _, in_memory, rows, pieces, updates, busy in conn.query(_TABLES)
    }


def object_counts(conn: Connection) -> dict[str, int]:
    return {kind: int(count) for kind, count in conn.query(_OBJECTS) if count}


def backup_problem(path: Path, plain_size: int | None) -> str | None:
    """Read the file to its end. What is inside was checked by the server when it was made."""
    size, start = 0, b""
    try:
        with open_unpacked(path) as fh:
            while piece := fh.read(PIECE):
                start = start or piece[:8]
                size += len(piece)
    except (OSError, EOFError, zlib.error) as exc:
        return f"cannot be read: {exc}"
    if not start.startswith(_MAGIC) or size < _SMALLEST:
        return "is not a SQL Server backup"
    if plain_size is not None and size != plain_size:
        return f"holds {size} bytes instead of {plain_size}"
    return None


def file_moves(files: list[dict[str, Any]], name: str, data: str, logs: str) -> list[tuple]:
    """Where each file of a database goes, under names that belong to the new database.

    The paths come from the server, so they show which kind of system it runs on.
    """
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", name)[:80] + "_" + _mark(name)[:6]
    moves = []
    for number, file in enumerate(files, 1):
        kind = file["Type"]
        if kind == "S":  # FILESTREAM and memory-optimized tables: a folder
            ending = ""
        elif kind == "L":
            ending = ".ldf"
        else:
            ending = ".mdf" if number == 1 else ".ndf"
        folder = logs if kind == "L" else data
        separator = "\\" if re.match(r"[A-Za-z]:|\\\\", folder) else "/"
        moves.append(
            (
                file["LogicalName"],
                f"{folder.rstrip('/' + chr(92))}{separator}{safe}_{number}{ending}",
            )
        )
    return moves


class SQLServer(Engine):
    name = "sqlserver"
    title = "SQL Server"
    load_tool = "RESTORE DATABASE"
    object_label = "indexes, constraints, views, code"
    oldest_scratch = (13,)
    restore_hint = "Drop it before you retry: DROP DATABASE"

    def __init__(self) -> None:
        self._compresses = True

    # -- connections

    def source(self, source: SourceConfig) -> Endpoint:
        return source_endpoint(source)

    def target(self, text: str, password_env: str | None = None) -> Endpoint:
        return target_endpoint(text, password_env)

    def version(self, server: Endpoint) -> tuple[tuple[int, ...], str]:
        with server.connect() as conn:
            number, edition = conn.query(
                "select convert(varchar(50), serverproperty('ProductVersion')),"
                " convert(varchar(100), serverproperty('Edition'))"
            )[0]
        # Backups can be restored on any build of the same version, so the build says nothing.
        major = int(number.split(".")[0])
        return (major,), f"{_NAMES.get(major, major)} ({number}, {edition})"

    def identity(self, server: Endpoint) -> Any:
        """The name can be the same on two copies of a machine, but not the time of the start."""
        with server.connect() as conn:
            return conn.query(
                "select convert(nvarchar(256), serverproperty('ServerName')),"
                " convert(varchar(30), create_date, 126) from sys.databases where name = 'tempdb'"
            )[0]

    # -- backing up

    def check_client(self, server_version: tuple[int, ...]) -> str:
        if server_version < self.oldest_scratch:
            raise ToolError("SQL Server before 2016 is not supported")
        return driver_version()

    def begin_run(self, server: Endpoint, cfg: Config) -> dict[str, Any]:
        with server.connect() as conn:
            kind, edition = conn.query(
                "select convert(int, serverproperty('EngineEdition')),"
                " convert(varchar(100), serverproperty('Edition'))"
            )[0]
        if kind in _CLOUD:
            raise ToolError(f"{edition} cannot write its backups into a folder")
        # Express and Web cannot compress backups, so it is done here.
        self._compresses = bool(cfg.backup.compress) and not (
            kind == _EXPRESS or edition.startswith("Web")
        )
        return {}

    def databases(self, server: Endpoint, exclude: list[str]) -> list[str]:
        with server.connect() as conn:
            rows = conn.query(
                "select name, state, state_desc from sys.databases"
                " where source_database_id is null order by name"
            )
        found = []
        for name, state, described in rows:
            if name in _SYSTEM or name in exclude or name.startswith("backup_guard_rt_"):
                continue
            if state in (1, 6):  # a standby copy, or switched off on purpose
                log.warning("  %s is left out, because it is %s", name, described.lower())
                continue
            found.append(name)
        return found

    def dump_suffix(self, cfg: Config) -> str:
        return ".bak" if self._compresses or not cfg.backup.compress else ".bak.gz"

    def dump_globals(self, server: Endpoint, out: Path, cfg: Config) -> None:
        passwords = cfg.backup.include_role_passwords
        with server.connect() as conn:
            statements = list(login_statements(conn, passwords))
        with out.open("x", encoding="utf-8") as fh:
            fh.write("-- Logins, server roles and their rights, SQL Server, by backup-guard\n")
            if not passwords:
                fh.write(
                    "-- Without passwords, so new logins are disabled. For each one you need:\n"
                    "--   ALTER LOGIN [...] WITH PASSWORD = '...'; ALTER LOGIN [...] ENABLE;\n"
                )
            for statement in statements:
                fh.write(f"{statement}\nGO\n")
            fh.write(f"{LOGINS_END}\n")

    def dump_database(
        self, server: Endpoint, database: str, out: Path, cfg: Config
    ) -> dict[str, Any]:
        limit = parse_duration(cfg.backup.timeout).total_seconds()
        folder = server.folder
        # The same name every time: after a crash, the next backup replaces the file.
        storage = cfg.backup.storage.resolve()
        name = f"{PREFIX}{_mark(f'{storage}:{storage.stat().st_ino}:{database}')}.bak"
        with server.connect(database, timeout=limit) as conn:
            path = folder.make(name)
            try:
                check_folder(conn, folder, name)
                before, objects = table_states(conn), object_counts(conn)
                settings = self._settings(conn)
                self._back_up(conn, database, folder.on_server(name), settings, cfg)
                if not path.stat().st_size:
                    raise ToolError(
                        f"the server wrote its backup, but {folder.local_dir} does not show it: "
                        "server_dir and local_dir have to be the same folder"
                    )
                conn.query(
                    f"restore verifyonly from disk = {text(folder.on_server(name))} with checksum"
                )
                info = self._compare(conn, before, objects, cfg)
                info["plain_size"] = path.stat().st_size
                folder.take(name, out, int(cfg.backup.compress))
            finally:
                folder.remove(name)
            info["settings"] = settings
        if settings.get("encrypted_by"):
            log.warning(
                "  %s: encrypted by the certificate %s; without a copy of it and its private key, "
                "this backup cannot be restored on another server",
                database,
                settings["encrypted_by"],
            )
        return info

    def _back_up(
        self, conn: Connection, database: str, path: str, settings: dict[str, str], cfg: Config
    ) -> None:
        options = ["copy_only", "checksum", "format", "init"]
        options.append("compression" if self._compresses else "no_compression")
        if self._compresses and settings.get("encrypted_by"):
            options.append("maxtransfersize = 1048576")  # or it would not be compressed at all
        sql = f"backup database {quote(database)} to disk = {text(path)} with {', '.join(options)}"
        give_up = time.monotonic() + parse_duration(cfg.backup.lock_timeout).total_seconds()
        while True:
            try:
                conn.query(sql)
                return
            except ServerFailed as exc:
                if _BUSY not in exc.codes or time.monotonic() > give_up:
                    raise
                log.info("  %s: another backup of it is running, waiting", database)
                time.sleep(5)

    @staticmethod
    def _settings(conn: Connection) -> dict[str, str]:
        """What the backup does not hold, or what a restore sets back."""
        row = conn.records(
            "select collation_name, compatibility_level, recovery_model_desc, is_broker_enabled,"
            " is_trustworthy_on, is_db_chaining_on, is_cdc_enabled from sys.databases"
            " where database_id = db_id()"
        )[0]
        found = {
            "collation": str(row["collation_name"]),
            "compatibility_level": str(row["compatibility_level"]),
            "recovery_model": str(row["recovery_model_desc"]).lower(),
        }
        for key in ("broker_enabled", "trustworthy_on", "db_chaining_on", "cdc_enabled"):
            if row[f"is_{key}"]:
                found[key] = "yes"
        by = conn.query(
            "select coalesce(c.name, a.name, convert(varchar(80), k.encryptor_thumbprint, 1))"
            " from sys.dm_database_encryption_keys k"
            " left join master.sys.certificates c on c.thumbprint = k.encryptor_thumbprint"
            " left join master.sys.asymmetric_keys a on a.thumbprint = k.encryptor_thumbprint"
            " where k.database_id = db_id() and k.encryption_state <> 1"
        )
        if by:
            found["encrypted_by"] = str(by[0][0])
        return found

    @staticmethod
    def _compare(
        conn: Connection,
        before: dict[str, TableState],
        objects: dict[str, int],
        cfg: Config,
    ) -> dict[str, Any]:
        """Which tables, rows and objects a restore has to bring back.

        Tables that nobody touched since before the backup began are counted exactly now. For
        the others, the number that the server keeps is close to what is in the backup.
        """
        after = table_states(conn)
        rows = {name: state.rows for name, state in before.items() if name in after}
        exact = []
        limit = cfg.backup.count_rows_max  # 0 turns it off
        readable = limit > 0
        for name in rows:
            state = before[name]
            if state != after[name] or state.busy or not state.can_be_exact or state.rows > limit:
                continue
            if not readable:
                break
            schema, table = _split(conn, name)
            try:
                count = conn.one(f"select count_big(*) from {quote(schema)}.{quote(table)}")  # noqa: S608
            except ServerFailed as exc:
                if 229 in exc.codes or 230 in exc.codes:  # no right to read tables
                    log.info("  no right to read tables, so rows are compared to estimates")
                    readable = False
                    continue
                raise
            rows[name] = int(count)
            exact.append(name)
        still = table_states(conn) if exact else after
        exact = [name for name in exact if still.get(name) == after[name]]
        info: dict[str, Any] = {"tables": len(rows), "table_rows": rows, "exact_counts": exact}
        if object_counts(conn) == objects:
            info["objects"] = objects
        else:
            log.info("  objects changed during the backup, so they are not compared later")
        return info

    # -- reading files, without a server

    def dump_problem(self, path: Path, entry: dict[str, Any]) -> str | None:
        return backup_problem(path, entry.get("plain_size"))

    def globals_problem(self, path: Path) -> str | None:
        try:
            with open_unpacked(path) as fh:
                end = fh.read().rstrip()[-200:].decode("utf-8", errors="replace")
        except OSError as exc:
            return f"cannot be read: {exc}"
        return None if end.endswith(LOGINS_END) else "is not complete"

    # -- restoring

    def create_database(self, server: Endpoint, name: str, settings: dict[str, str]) -> str:
        """RESTORE creates it, and refuses to when there is one of that name."""
        if not name or len(name) > 128:
            raise ToolError("the name of a database has 1 to 128 characters")
        with server.connect() as conn:
            if conn.query("select 1 from sys.databases where name = %s", name):
                raise DatabaseExists(name)
        return ""

    def drop_database(self, server: Endpoint, name: str) -> None:
        with server.connect() as conn:
            state = conn.one("select state from sys.databases where name = %s", name)
            if state is None:
                return
            if state == 0:
                conn.query(
                    f"alter database {quote(name)} set single_user with rollback immediate;"
                    f" drop database {quote(name)}"
                )
            else:
                conn.query(f"drop database {quote(name)}")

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
        folder = server.folder
        file = f"{PREFIX}{random_secrets.token_hex(8)}.bak"
        with server.connect(timeout=timeout) as conn:
            place = folder.make(file)
            try:
                check_folder(conn, folder, file)
                with open_unpacked(path) as source, place.open("wb") as target:
                    while piece := source.read(PIECE):
                        target.write(piece)
                self._restore(conn, name, folder.on_server(file), scratch)
            finally:
                folder.remove(file)
            notes = []
            if scratch:
                conn.query(f"dbcc checkdb({text(name)}) with no_infomsgs, all_errormsgs")
                notes.append("DBCC CHECKDB found nothing")
            else:
                notes += self._differences(conn, name, entry.get("settings") or {})
            if keep_owners and (users := self._without_login(conn, name)):
                notes.append(f"users without a login on this server: {_listed(users)}")
        return Loaded(note="; ".join(notes))

    @staticmethod
    def _restore(conn: Connection, name: str, file: str, scratch: bool) -> None:
        files = conn.records(f"restore filelistonly from disk = {text(file)}")
        data, logs = conn.query(
            "select convert(nvarchar(500), serverproperty('InstanceDefaultDataPath')),"
            " convert(nvarchar(500), serverproperty('InstanceDefaultLogPath'))"
        )[0]
        moves = file_moves(files, name, data, logs)
        options = ["checksum", *(f"move {text(old)} to {text(new)}" for old, new in moves)]
        if scratch:
            options.append("restricted_user")
        # Without REPLACE, so nothing that is already there can be overwritten.
        conn.query(
            f"restore database {quote(name)} from disk = {text(file)} with {', '.join(options)}"
        )

    @staticmethod
    def _differences(conn: Connection, name: str, settings: dict[str, str]) -> list[str]:
        """Settings that a restore switches off, because the new server has to agree to them."""
        now = conn.records(f"select * from sys.databases where name = {text(name)}")[0]
        said = {
            "broker_enabled": "Service Broker",
            "trustworthy_on": "TRUSTWORTHY",
            "db_chaining_on": "DB_CHAINING",
            "cdc_enabled": "change data capture",
        }
        off = [word for key, word in said.items() if key in settings and not now[f"is_{key}"]]
        return [f"was on, and is off now: {', '.join(off)}"] if off else []

    @staticmethod
    def _without_login(conn: Connection, name: str) -> list[str]:
        rows = conn.query(
            f"select p.name from {quote(name)}.sys.database_principals p"  # noqa: S608
            " left join sys.server_principals s on s.sid = p.sid"
            " where p.type in ('S', 'U', 'G') and p.principal_id > 4 and s.sid is null"
            " and p.authentication_type in (1, 3) order by 1"
        )
        return [row[0] for row in rows]

    # -- looking into a restored database

    def tables(self, server: Endpoint, name: str) -> set[str]:
        with server.connect(name) as conn:
            return set(table_states(conn))

    @contextmanager
    def row_counter(self, server: Endpoint, name: str) -> Iterator[Callable[[str], int]]:
        with server.connect(name) as conn:

            def count(table: str) -> int:
                schema, own = _split(conn, table)
                sql = f"select count_big(*) from {quote(schema)}.{quote(own)}"  # noqa: S608
                return int(conn.one(sql))

            yield count

    def objects(self, server: Endpoint, name: str) -> dict[str, int]:
        with server.connect(name) as conn:
            return object_counts(conn)

    def fetch_one(self, server: Endpoint, name: str, sql: str) -> Row | None:
        with server.connect(name) as conn:
            rows = conn.query(sql)
        return rows[0] if rows else None

    def analyze(self, server: Endpoint, name: str) -> None:
        """The statistics are part of the backup."""

    # -- doctor

    def tool_findings(self, cfg: Config) -> list[Finding]:
        try:
            return [(True, f"{driver_version()} found; no SQL Server software is needed")]
        except ToolError as exc:
            return [(False, str(exc))]

    def source_findings(self, cfg: Config) -> list[Finding]:
        source = self.source(cfg.source)
        try:
            version, described = self.version(source)
        except Exception as exc:
            return [(False, f"cannot connect to source: {mask(str(exc)).strip()}")]
        found: list[Finding] = [(True, f"source {source.describe()} is {self.title} {described}")]
        try:
            self.check_client(version)
            self.begin_run(source, cfg)
        except ToolError as exc:
            return [*found, (False, str(exc))]
        with source.connect() as conn:
            found += folder_findings(conn, source.folder, "source")
            for right in ("VIEW SERVER STATE", "CREATE ANY DATABASE"):
                if not conn.one("select has_perms_by_name(null, null, %s)", right):
                    found.append((False, f"backups need: GRANT {right} TO {quote(source.user)}"))
            names = cfg.source.databases
            if names == "all":
                names = self.databases(source, cfg.source.exclude)
                jobs = self._agent_jobs(conn)
                if jobs:
                    text = f"msdb with {jobs} SQL Server Agent job(s) is not part of 'all'"
                    found.append((True, f"{text} (consider naming it in source.databases)"))
            refused = [
                name
                for name in names
                if not conn.one(
                    "select has_perms_by_name(quotename(%s), 'DATABASE', 'BACKUP DATABASE')", name
                )
            ]
        if refused:
            found.append((False, f"no right to back up, or no such database: {_listed(refused)}"))
        found.append((bool(names), f"{len(names)} database(s) to back up: {_listed(names)}"))
        return found

    @staticmethod
    def _agent_jobs(conn: Connection) -> int:
        try:
            return int(conn.one("select count(*) from msdb.dbo.sysjobs") or 0)
        except ServerFailed:  # no right to look
            return 0

    def scratch_findings(self, source: Endpoint, scratch: Endpoint) -> list[Finding]:
        with scratch.connect() as conn:
            found = folder_findings(conn, scratch.folder, "scratch server")
            if not conn.one("select is_srvrolemember('sysadmin')"):
                need = f"ALTER SERVER ROLE sysadmin ADD MEMBER {quote(scratch.user)}"
                found.append((False, f"restore tests on the scratch server need: {need}"))
        return found


def _split(conn: Connection, table: str) -> tuple[str, str]:
    """Schema and name of a table, also when one of them has a dot in it."""
    if table.count(".") == 1:
        schema, _, name = table.partition(".")
        return schema, name
    rows = conn.query(
        "select s.name, t.name from sys.tables t join sys.schemas s on s.schema_id = t.schema_id"
        " where s.name + '.' + t.name = %s",
        table,
    )
    if len(rows) != 1:
        raise ToolError(f"there is no table {table}, or more than one")
    return rows[0]


def server_sees(conn: Connection, path: str) -> bool:
    try:
        return bool(conn.one("select file_exists from sys.dm_os_file_exists(%s)", path))
    except ServerFailed as exc:
        if 208 not in exc.codes:  # before SQL Server 2017 there is only this one
            raise
    return bool(conn.one("exec master.dbo.xp_fileexist %s", path))


def check_folder(conn: Connection, folder: SharedFolder, name: str) -> None:
    if not server_sees(conn, folder.on_server(name)):
        raise ToolError(
            f"the server does not see the file {name} in {folder.server_dir} that backup-guard "
            f"made in {folder.local_dir}: server_dir and local_dir have to be the same folder, "
            "and the server's account needs access to it"
        )


def folder_findings(conn: Connection, folder: SharedFolder, where: str) -> list[Finding]:
    if problem := folder.problem():
        return [(False, f"{where}: {problem}")]
    name = f"{PREFIX}{random_secrets.token_hex(8)}.tmp"
    try:
        folder.make(name)
        check_folder(conn, folder, name)
    except ToolError as exc:
        return [(False, f"{where}: {exc}")]
    finally:
        folder.remove(name)
    found: list[Finding] = [(True, f"the {where} and backup-guard both see {folder.local_dir}")]
    if folder.is_open_to_all():
        advice = "give it to the group of the server and run: chmod 2770"
        found.append((False, f"every user can look into {folder.local_dir}; {advice}"))
    return found


# --------------------------------------------------------------------------- logins


def login_statements(conn: Connection, passwords: bool) -> Iterator[str]:
    logins = conn.query("""
        select p.name, p.type, p.sid, p.is_disabled, p.default_database_name,
               p.default_language_name, coalesce(l.is_policy_checked, 0),
               coalesce(l.is_expiration_checked, 0), l.password_hash
        from sys.server_principals p left join sys.sql_logins l on l.principal_id = p.principal_id
        where p.type in ('S', 'U', 'G', 'E', 'X') and p.principal_id > 1 and p.name not like '##%'
          and p.name not like 'NT %' and p.name not like 'BUILTIN%'
        order by p.name""")
    hidden = [row[0] for row in logins if row[1] == "S" and row[8] is None]
    if passwords and hidden:
        raise ToolError(
            f"cannot read the password hashes of {_listed(hidden)}: that needs CONTROL SERVER, or "
            "set backup.include_role_passwords to false"
        )
    for name, kind, sid, disabled, database, language, policy, expiration, digest in logins:
        yield from _login(name, kind.strip(), bytes(sid), language, digest if passwords else None)
        q = quote(name)
        if kind.strip() == "S":
            on = "ON" if policy else "OFF"
            also = "ON" if expiration else "OFF"
            yield f"ALTER LOGIN {q} WITH CHECK_POLICY = {on}, CHECK_EXPIRATION = {also};"
        if database and database != "master":
            yield (
                f"IF DB_ID({text(database)}) IS NOT NULL"
                f" ALTER LOGIN {q} WITH DEFAULT_DATABASE = {quote(database)};"
            )
        if disabled or (kind.strip() == "S" and not passwords):
            yield f"ALTER LOGIN {q} DISABLE;"
    for (role,) in conn.query(
        "select name from sys.server_principals where type = 'R' and is_fixed_role = 0"
        " and name <> 'public' and name not like '##%' order by name"
    ):
        yield f"IF SUSER_ID({text(role)}) IS NULL CREATE SERVER ROLE {quote(role)};"
    for role, member in conn.query("""
        select r.name, m.name from sys.server_role_members x
        join sys.server_principals r on r.principal_id = x.role_principal_id
        join sys.server_principals m on m.principal_id = x.member_principal_id
        where m.principal_id > 1 and m.name not like '##%' and m.name not like 'NT %'
          and m.name not like 'BUILTIN%' order by 1, 2"""):
        yield f"ALTER SERVER ROLE {quote(role)} ADD MEMBER {quote(member)};"
    for state, right, name in conn.query("""
        select x.state, x.permission_name, p.name from sys.server_permissions x
        join sys.server_principals p on p.principal_id = x.grantee_principal_id
        where x.class = 100 and p.principal_id > 2 and p.name not like '##%'
          and p.name not like 'NT %' and p.name not like 'BUILTIN%' order by 3, 2"""):
        verb = "DENY" if state.strip() == "D" else "GRANT"
        more = " WITH GRANT OPTION" if state.strip() == "W" else ""
        yield f"{verb} {right} TO {quote(name)}{more};"


def _login(
    name: str, kind: str, sid: bytes, language: str | None, digest: bytes | None
) -> Iterator[str]:
    missing = f"IF SUSER_ID({text(name)}) IS NULL"
    if kind != "S":
        where = "WINDOWS" if kind in ("U", "G") else "EXTERNAL PROVIDER"
        yield f"{missing} CREATE LOGIN {quote(name)} FROM {where};"
        return
    # The SID ties the login to its users in the databases, so it has to stay the same.
    more = f"SID = 0x{sid.hex().upper()}, CHECK_POLICY = OFF"
    if language:
        more += f", DEFAULT_LANGUAGE = {quote(language)}"
    if digest is not None:
        yield (
            f"{missing} CREATE LOGIN {quote(name)}"
            f" WITH PASSWORD = 0x{bytes(digest).hex().upper()} HASHED, {more};"
        )
        return
    command = f"CREATE LOGIN {quote(name)} WITH PASSWORD = N'Aa1!"
    yield (
        f"{missing} BEGIN\n"
        "DECLARE @word nvarchar(40) = CONVERT(nvarchar(40), NEWID());\n"
        f"EXEC({text(command)} + @word + {text(chr(39) + ', ' + more)});\nEND;"
    )
