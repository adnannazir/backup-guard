"""SAP HANA: its own data backup of each tenant database, recovered into a new tenant.

HANA writes several files for each backup, into a folder that backup-guard sees too (see
shared.py). They are kept together in one tar file. A restore test creates a tenant on a scratch
system, recovers the backup into it, and has HANA check every table before it is dropped.
"""

from __future__ import annotations

import gzip
import hashlib
import logging
import re
import secrets as random_secrets
import tarfile
import time
import zlib
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PureWindowsPath
from typing import IO, Any

from .config import Config, SourceConfig
from .crypto import open_unpacked
from .durations import parse_duration
from .engine import DatabaseExists, Engine, Finding, Loaded, Row
from .hanatools import (
    SYSTEM_DATABASE,
    Connection,
    Endpoint,
    HanaFailed,
    driver_version,
    quote,
    source_endpoint,
    target_endpoint,
    tenant_name,
    text,
)
from .secrets import mask, register
from .shared import PIECE, PREFIX, SharedFolder
from .tools import ToolError

log = logging.getLogger(__name__)

SETTINGS_END = "-- backup-guard: all settings written"
SCRATCH = "BACKUP_GUARD_RT_"
_PART = re.compile(r"databackup_\d+_\d+")
_NO_RIGHT = 258
_START_LIMIT = 900.0  # seconds, for a tenant to accept connections

_USER_SCHEMAS = """
    select schema_name from schemas where schema_name <> 'SYS'
      and left(schema_name, 4) <> '_SYS' and left(schema_owner, 4) <> '_SYS'
"""
# What a table looked like at one moment. The raw numbers count every version of every row, so
# they grow with each change until a merge, which shows in the time of the last one.
_TABLES = f"""
    select t.schema_name, t.table_name, t.table_type,
           coalesce(c.records, r.record_count, 0), coalesce(c.raw, 0),
           coalesce(c.merged, ''), coalesce(c.loaded, 0),
           case when l.object_name is null then 0 else 1 end
    from tables t
    left join (select schema_name, table_name, sum(record_count) as records,
                      sum(raw_record_count_in_main + raw_record_count_in_delta) as raw,
                      to_varchar(max(greatest(coalesce(last_merge_time, create_time), create_time)))
                          as merged,
                      min(case when loaded = 'NO' then 0 else 1 end) as loaded
               from m_cs_tables where is_replica = 'FALSE' group by schema_name, table_name) c
      on c.schema_name = t.schema_name and c.table_name = t.table_name
    left join (select schema_name, table_name, sum(record_count) as record_count
               from m_rs_tables group by schema_name, table_name) r
      on r.schema_name = t.schema_name and r.table_name = t.table_name
    left join (select distinct schema_name, object_name from m_object_locks) l
      on l.schema_name = t.schema_name and l.object_name = t.table_name
    where t.is_temporary = 'FALSE' and t.is_system_table = 'FALSE'
      and t.schema_name in ({_USER_SCHEMAS})
"""
_OBJECTS = f"""
    select lower(object_type), count(*) from objects
    where object_type <> 'SCHEMA' and schema_name in ({_USER_SCHEMAS}) group by object_type
    union all select 'schema', count(*) from ({_USER_SCHEMAS})
    union all select 'user', count(*) from users
    union all select 'role', count(*) from roles
"""


@dataclass(frozen=True)
class TableState:
    kind: str
    rows: int
    raw: int
    merged: str
    loaded: bool
    busy: bool


def _mark(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()[:16]


def _listed(items: list[str], limit: int = 5) -> str:
    return ", ".join(items[:limit]) + (" ..." if len(items) > limit else "")


def _new_password() -> str:
    """It fits the usual password rules, and is never shown."""
    password = f"Bg7{random_secrets.token_hex(16)}Z"
    register(password)
    return password


def table_states(conn: Connection) -> dict[str, TableState]:
    return {
        f"{schema}.{name}": TableState(
            str(kind), int(rows), int(raw), str(merged), bool(loaded), bool(busy)
        )
        for schema, name, kind, rows, raw, merged, loaded, busy in conn.query(_TABLES)
    }


def object_counts(conn: Connection) -> dict[str, int]:
    return {kind: int(count) for kind, count in conn.query(_OBJECTS) if count}


# --------------------------------------------------------------------------- the tar file


def pack(folder: SharedFolder, prefix: str, names: list[str], out: Path, level: int) -> None:
    """Put the files of a backup into one, without the part of their names that is ours."""

    def write(target: IO[bytes]) -> None:
        with tarfile.open(fileobj=target, mode="w|", format=tarfile.PAX_FORMAT) as tar:
            for name in names:
                path = folder.here(name)
                info = tarfile.TarInfo(name.removeprefix(prefix + "_"))
                info.size, info.mode, info.mtime = path.stat().st_size, 0o600, int(time.time())
                with path.open("rb") as source:
                    tar.addfile(info, source)

    try:
        with out.open("xb") as raw:
            if out.suffix == ".gz":
                with gzip.GzipFile(out.stem, "wb", level, raw) as packed:
                    write(packed)
            else:
                write(raw)
    except PermissionError:
        raise ToolError(
            f"cannot read the backup in {folder.local_dir}: the server lets only its own group "
            "read it, so give that folder to this group and run chmod 2770 on it"
        ) from None


def unpack(path: Path, folder: SharedFolder, prefix: str) -> list[str]:
    """The other way round. Returns the names of the new files."""
    made = []
    with open_unpacked(path) as fh, tarfile.open(fileobj=fh, mode="r|") as tar:
        for info in tar:
            source = tar.extractfile(info)
            if not _PART.fullmatch(info.name) or source is None:
                raise ToolError(f"{path.name} is not a SAP HANA backup")
            name = f"{prefix}_{info.name}"
            made.append(name)
            with folder.make(name).open("wb") as target:
                while piece := source.read(PIECE):
                    target.write(piece)
    return made


def contents(path: Path) -> dict[str, int]:
    """Read the file to its end. Returns the sizes of the files in it."""
    found = {}
    with open_unpacked(path) as fh:
        with tarfile.open(fileobj=fh, mode="r|") as tar:
            for info in tar:
                size, source = 0, tar.extractfile(info)
                while source and (piece := source.read(PIECE)):
                    size += len(piece)
                found[info.name] = size
        while fh.read(PIECE):  # up to the checksum of gzip
            pass
    return found


class Hana(Engine):
    name = "hana"
    title = "SAP HANA"
    load_tool = "RECOVER DATA"
    object_label = "indexes, views, procedures, users"
    oldest_scratch = (2,)
    restore_hint = "Drop it before you retry: ALTER SYSTEM STOP DATABASE, and then DROP DATABASE"

    def __init__(self) -> None:
        # Tenants made for restore tests, with the password that their SYSTEM user got.
        self._opened: dict[str, str] = {}

    # -- connections

    def source(self, source: SourceConfig) -> Endpoint:
        return source_endpoint(source)

    def target(self, text: str, password_env: str | None = None) -> Endpoint:
        return target_endpoint(text, password_env)

    def version(self, server: Endpoint) -> tuple[tuple[int, ...], str]:
        with server.connect() as conn:
            name, number = conn.query("select database_name, version from m_database")[0]
        if name != SYSTEM_DATABASE:
            raise ToolError(
                f"{server.describe()} is the tenant {name}; give the port of the system database, "
                "which is 3NN13 for the instance NN"
            )
        parts = [int(part) for part in number.split(".")[:4]]
        return tuple(parts), ".".join(number.split(".")[:4])

    def identity(self, server: Endpoint) -> Any:
        with server.connect() as conn:
            system, host, start = conn.query(
                "select system_id, host, to_varchar(start_time) from m_database"
            )[0]
        return system, host, start

    def _inside(self, server: Endpoint, name: str, timeout: float | None = None) -> Any:
        tenant = tenant_name(name)
        if password := self._opened.get(tenant):
            return server.tenant(tenant, "SYSTEM", password, timeout)
        return server.tenant(tenant, timeout=timeout)

    # -- backing up

    def check_client(self, server_version: tuple[int, ...]) -> str:
        if server_version < self.oldest_scratch:
            raise ToolError("SAP HANA before 2.0 is not supported")
        return driver_version()

    def databases(self, server: Endpoint, exclude: list[str]) -> list[str]:
        left_out = {name.upper() for name in exclude}
        found = []
        with server.connect() as conn:
            rows = conn.query(
                "select database_name, active_status from m_databases order by database_name"
            )
        for name, active in rows:
            if name == SYSTEM_DATABASE or name in left_out or name.startswith(SCRATCH):
                continue
            if active == "NO":
                log.warning("  %s is left out, because it is stopped", name)
                continue
            found.append(name)
        return found

    def dump_suffix(self, cfg: Config) -> str:
        return ".tar.gz" if cfg.backup.compress else ".tar"

    def dump_globals(self, server: Endpoint, out: Path, cfg: Config) -> None:
        with server.connect() as conn:
            statements = list(setting_statements(conn))
        with out.open("x", encoding="utf-8") as fh:
            fh.write(
                "-- Tenants and changed settings, SAP HANA, by backup-guard\n"
                "-- Users and roles are part of the backup of each tenant. Those of the system\n"
                "-- database are only in a backup of SYSTEMDB, which you make with SAP's tools.\n"
            )
            for statement in statements:
                fh.write(f"{statement}\n")
            fh.write(f"{SETTINGS_END}\n")

    def dump_database(
        self, server: Endpoint, database: str, out: Path, cfg: Config
    ) -> dict[str, Any]:
        if database.upper() == SYSTEM_DATABASE:
            raise ToolError(
                "a backup of SYSTEMDB can only be recovered over the same system, so it cannot be "
                "tested; make it with SAP's tools"
            )
        tenant = tenant_name(database)
        limit = parse_duration(cfg.backup.timeout).total_seconds()
        folder = server.folder
        if problem := folder.problem():
            raise ToolError(problem)
        # The same name every time: after a crash, the next backup removes the files.
        storage = cfg.backup.storage.resolve()
        prefix = f"{PREFIX}{_mark(f'{storage}:{storage.stat().st_ino}:{tenant}')}"
        folder.remove(*folder.names(prefix))
        with server.connect(limit) as conn, self._look_inside(server, tenant) as inside:
            before, objects = table_states(inside), object_counts(inside)
            try:
                self._wait_for_others(conn, tenant, cfg)
                conn.query(
                    f"backup data for {tenant} using file ({text(folder.on_server(prefix))})"
                )
                sizes = self._check_files(conn, tenant, folder, prefix)
                info = self._compare(inside, before, objects, cfg)
                pack(folder, prefix, sorted(sizes), out, int(cfg.backup.compress))
            finally:
                folder.remove(*folder.names(prefix))
            info["parts"] = {name.removeprefix(prefix + "_"): size for name, size in sizes.items()}
            info["settings"] = self._settings(conn, tenant)
        if info["settings"].get("encrypted"):
            log.warning(
                "  %s: HANA encrypts its backups. A new tenant does not have the keys for that, so "
                "this one cannot be tested or restored here; use backup.encryption instead",
                tenant,
            )
        return info

    @contextmanager
    def _look_inside(self, server: Endpoint, tenant: str) -> Iterator[Connection]:
        try:
            with server.tenant(tenant) as conn:
                conn.query("select 1 from dummy")
                yield conn
        except HanaFailed as exc:
            if exc.code != 10:
                raise
            raise ToolError(
                f"the tenant {tenant} refuses the user {server.tenant_user}, who is needed to see "
                "its tables; set source.tenant_user and source.tenant_password_env"
            ) from exc

    @staticmethod
    def _wait_for_others(conn: Connection, tenant: str, cfg: Config) -> None:
        give_up = time.monotonic() + parse_duration(cfg.backup.lock_timeout).total_seconds()
        said = False
        while conn.one(
            "select count(*) from sys_databases.m_backup_catalog where database_name = ?"
            " and state_name = 'running' and entry_type_name <> 'log backup'",
            tenant,
        ):
            if time.monotonic() > give_up:
                raise ToolError("another backup of it is still running")
            if not said:
                log.info("  %s: another backup of it is running, waiting", tenant)
                said = True
            time.sleep(5)

    @staticmethod
    def _check_files(
        conn: Connection, tenant: str, folder: SharedFolder, prefix: str
    ) -> dict[str, int]:
        """Are all files here that HANA says it wrote, in their full size? Returns the sizes."""
        rows = conn.query(
            "select f.destination_path, coalesce(f.compressed_size, f.backup_size),"
            " c.state_name, c.message"
            " from sys_databases.m_backup_catalog_files f"
            " join sys_databases.m_backup_catalog c"
            " on c.database_name = f.database_name and c.entry_id = f.entry_id"
            " where f.database_name = ? and f.source_type_name in ('volume', 'topology')"
            " and f.entry_id = (select max(entry_id) from sys_databases.m_backup_catalog"
            " where database_name = ? and entry_type_name = 'complete data backup')",
            tenant,
            tenant,
        )
        wrote = {PureWindowsPath(path).name: int(size or 0) for path, size, _, _ in rows}
        if not wrote or any(not name.startswith(prefix) for name in wrote):
            raise ToolError("the backup is not in HANA's catalog; run it again")
        if bad := [message for _, _, state, message in rows if state != "successful"]:
            raise ToolError(f"HANA says about its backup: {bad[0]}")
        sizes = {name: folder.here(name).stat().st_size for name in folder.names(prefix)}
        if missing := sorted(set(wrote) - set(sizes)):
            raise ToolError(
                f"HANA wrote {_listed(missing)} into {folder.server_dir}, but {folder.local_dir} "
                "does not show it: server_dir and local_dir have to be the same folder. Delete "
                f"the files {prefix}* on the server yourself"
            )
        for name, size in wrote.items():
            if sizes[name] < size:
                raise ToolError(f"{name} has {sizes[name]} bytes, HANA wrote {size}")
        return sizes

    @staticmethod
    def _compare(
        inside: Connection,
        before: dict[str, TableState],
        objects: dict[str, int],
        cfg: Config,
    ) -> dict[str, Any]:
        """Which tables, rows and objects a recovery has to bring back.

        HANA keeps the exact number of rows of column tables in memory. It is what the backup
        holds when nobody changed the table from before the backup until now.
        """
        after = table_states(inside)
        rows = {name: state.rows for name, state in before.items() if name in after}
        exact = [
            name
            for name in rows
            if before[name] == after[name]
            and before[name].kind == "COLUMN"
            and before[name].loaded
            and not before[name].busy
            and rows[name] <= cfg.backup.count_rows_max
        ]
        if not cfg.backup.count_rows_max:
            exact = []
        info: dict[str, Any] = {"tables": len(rows), "table_rows": rows, "exact_counts": exact}
        if object_counts(inside) == objects:
            info["objects"] = objects
        else:
            log.info("  objects changed during the backup, so they are not compared later")
        return info

    @staticmethod
    def _settings(conn: Connection, tenant: str) -> dict[str, str]:
        encrypted = conn.query(
            "select 1 from sys_databases.m_encryption_overview where database_name = ?"
            " and scope = 'BACKUP' and is_encryption_active = 'TRUE'",
            tenant,
        )
        return {"encrypted": "yes"} if encrypted else {}

    # -- reading files, without a server

    def dump_problem(self, path: Path, entry: dict[str, Any]) -> str | None:
        try:
            found = contents(path)
        except (OSError, EOFError, zlib.error, tarfile.TarError) as exc:
            return f"cannot be read: {exc}"
        if found != entry.get("parts"):
            return "does not hold the files that HANA wrote"
        return None

    def globals_problem(self, path: Path) -> str | None:
        try:
            with open_unpacked(path) as fh:
                end = fh.read().rstrip()[-200:].decode("utf-8", errors="replace")
        except OSError as exc:
            return f"cannot be read: {exc}"
        return None if end.endswith(SETTINGS_END) else "is not complete"

    # -- restoring

    def create_database(self, server: Endpoint, name: str, settings: dict[str, str]) -> str:
        tenant = tenant_name(name)
        with server.connect() as conn:
            if conn.query("select 1 from m_databases where database_name = ?", tenant):
                raise DatabaseExists(tenant)
            conn.query(
                f"create database {tenant} system user password {quote(_new_password())} no start"
            )
            if tenant.startswith(SCRATCH):  # its log is of no use to anybody
                conn.query(
                    f"alter system alter configuration ('global.ini', 'DATABASE', '{tenant}')"
                    " set ('persistence', 'enable_auto_log_backup') = 'no',"
                    " ('persistence', 'log_mode') = 'overwrite'"
                )
        return "" if tenant == name or tenant.startswith(SCRATCH) else f"HANA calls it {tenant}"

    def drop_database(self, server: Endpoint, name: str) -> None:
        tenant = tenant_name(name)
        with server.connect() as conn:
            state = conn.one(
                "select active_status from m_databases where database_name = ?", tenant
            )
            if state is None:
                return
            if state != "NO":
                conn.query(f"alter system stop database {tenant} immediate")
            conn.query(f"drop database {tenant}")
        self._opened.pop(tenant, None)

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
        tenant = tenant_name(name)
        folder = server.folder
        if problem := folder.problem():
            raise ToolError(problem)
        prefix = f"{PREFIX}{random_secrets.token_hex(8)}"
        try:
            try:
                unpack(path, folder, prefix)
            except (tarfile.TarError, EOFError, zlib.error, OSError) as exc:
                raise ToolError(f"{path.name} cannot be unpacked: {exc}") from exc
            with server.connect(timeout) as conn:
                file = text(folder.on_server(prefix))
                conn.query(f"recover data for {tenant} using file ({file}) clear log")
        finally:
            folder.remove(*folder.names(prefix))
        if not scratch:
            return Loaded(note="its users and their passwords are those of the original")
        self._open_up(server, tenant, timeout)
        with self._inside(server, tenant, timeout) as inside:
            self._check(inside)
        return Loaded(note="HANA's check of the catalog and of all tables found nothing")

    def _open_up(self, server: Endpoint, tenant: str, timeout: float | None) -> None:
        """Get into a copy, whose users have passwords that only the original's owner knows."""
        first, password = _new_password(), _new_password()
        with server.connect(timeout) as conn:
            conn.query(f"alter system stop database {tenant} immediate")
            conn.query(f"alter database {tenant} system user password {quote(first)}")
            conn.query(f"alter system start database {tenant}")
        give_up = time.monotonic() + _START_LIMIT
        while True:
            try:
                with server.tenant(tenant, "SYSTEM", first, timeout) as inside:
                    # HANA wants a new one before it allows anything else.
                    inside.query(f"alter user system password {quote(password)}")
                break
            except HanaFailed:
                if time.monotonic() > give_up:
                    raise
                time.sleep(2)
        self._opened[tenant] = password

    @staticmethod
    def _check(inside: Connection) -> None:
        for what, call in (
            ("catalog", "call check_catalog('CHECK', '', '', '')"),
            ("tables", "call check_table_consistency('CHECK', null, null)"),
        ):
            rows = [r for r in inside.query(call) if "INFO" not in map(str, r)]
            if rows:
                listed = "; ".join(" ".join(str(v) for v in row if v) for row in rows[:3])
                raise ToolError(f"HANA's check of the {what} found {len(rows)} fault(s): {listed}")

    # -- looking into a restored database

    def tables(self, server: Endpoint, name: str) -> set[str]:
        try:
            with self._inside(server, name) as conn:
                return set(table_states(conn))
        except HanaFailed as exc:
            if exc.code != 10:
                raise
            raise ToolError(
                f"{tenant_name(name)} is recovered and running, but it refuses the user "
                f"{server.tenant_user}, so its tables were not compared with the backup; give a "
                "user of the original with tenant_user=... tenant_password=..."
            ) from exc

    @contextmanager
    def row_counter(self, server: Endpoint, name: str) -> Iterator[Callable[[str], int]]:
        with self._inside(server, name) as conn:
            names = {
                f"{schema}.{table}": (schema, table)
                for schema, table in conn.query("select schema_name, table_name from tables")
            }

            def count(table: str) -> int:
                schema, own = names[table]
                full = f"{quote(schema)}.{quote(own)}"
                try:
                    return int(conn.one(f"select count(*) from {full}"))  # noqa: S608
                except HanaFailed as exc:
                    if exc.code != _NO_RIGHT:
                        raise
                # Not even SYSTEM may read the tables of others, but HANA tells how many rows a
                # table has. For a column table it only knows that once the table is loaded.
                number = conn.one(
                    "select sum(record_count) from m_rs_tables"
                    " where schema_name = ? and table_name = ?",
                    schema,
                    own,
                )
                if number is None:
                    try:
                        conn.query(f"load {full} delta")
                    except HanaFailed as exc:
                        if exc.code != _NO_RIGHT:
                            raise
                        raise ToolError(
                            f"{tenant_name(name)} is there, but its rows cannot be counted: GRANT "
                            f"TABLE ADMIN TO {server.tenant_user}, or give a user who may read them"
                        ) from exc
                    number = conn.one(
                        "select sum(record_count) from m_cs_tables"
                        " where schema_name = ? and table_name = ? and is_replica = 'FALSE'",
                        schema,
                        own,
                    )
                return int(number or 0)

            yield count

    def objects(self, server: Endpoint, name: str) -> dict[str, int]:
        with self._inside(server, name) as conn:
            return object_counts(conn)

    def fetch_one(self, server: Endpoint, name: str, sql: str) -> Row | None:
        sql = sql.strip().rstrip(";")
        tenant = tenant_name(name)
        with self._inside(server, tenant) as conn:
            try:
                rows = conn.query(sql)
            except HanaFailed as exc:
                if exc.code != _NO_RIGHT or tenant not in self._opened:
                    raise
                rows = self._as_owner(server, tenant, conn, sql, exc)
        return rows[0] if rows else None

    @staticmethod
    def _as_owner(
        server: Endpoint, tenant: str, conn: Connection, sql: str, refused: HanaFailed
    ) -> list[tuple]:
        """Run a check as the owner of the schema that it reads, which is fine in a copy."""
        owners = []
        for schema, owner in conn.query(
            "select schema_name, schema_owner from schemas where schema_owner <> 'SYS'"
        ):
            pattern = rf'"{re.escape(schema)}"|(?<![\w"])(?i:{re.escape(schema)})(?![\w"])'
            simple = re.fullmatch(r"[A-Z][A-Z0-9_#$]*", owner)  # no other name fits below
            if simple and re.search(pattern, sql) and owner not in ("SYSTEM", *owners):
                owners.append(owner)
        for owner in owners:
            password = _new_password()
            try:
                conn.query(
                    f"alter user {owner} password {quote(password)} no force_first_password_change"
                )
                with server.tenant(tenant, owner, password) as mine:
                    return mine.query(sql)
            except HanaFailed as exc:
                log.debug("  as %s: %s", owner, exc)
        raise refused

    def analyze(self, server: Endpoint, name: str) -> None:
        """The statistics are part of the backup."""

    # -- doctor

    def tool_findings(self, cfg: Config) -> list[Finding]:
        try:
            return [(True, f"{driver_version()} found; no other SAP software is needed")]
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
        except ToolError as exc:
            return [*found, (False, str(exc))]
        found += folder_findings(source.folder, "source")
        with source.connect() as conn:
            found += _missing_rights(
                conn, source.user, "backups", "DATABASE BACKUP OPERATOR", "CATALOG READ"
            )
            names = cfg.source.databases
            if names == "all":
                names = self.databases(source, cfg.source.exclude)
            if others := conn.query(
                "select distinct database_name from sys_databases.m_backup_catalog"
                " where entry_type_name in ('differential data backup', 'incremental data backup')"
                " and utc_start_time > add_days(current_utctimestamp, -30) order by 1"
            ):
                listed = _listed([row[0] for row in others])
                text = f"other tools make incremental or differential backups of {listed}"
                found.append((False, f"{text}, which will build on those of backup-guard"))
        for name in names:
            with source.connect() as conn:
                if self._settings(conn, name.upper()):
                    text = f"HANA encrypts the backups of {name}, so they cannot be restore-tested"
                    found.append((False, f"{text}; use backup.encryption instead"))
            try:
                with self._look_inside(source, tenant_name(name)) as inside:
                    found += _missing_rights(
                        inside, source.tenant_user, f"backups of {name}", "CATALOG READ"
                    )
            except ToolError as exc:
                found.append((False, str(exc)))
        found.append((bool(names), f"{len(names)} tenant(s) to back up: {_listed(names)}"))
        return found

    def scratch_findings(self, source: Endpoint, scratch: Endpoint) -> list[Finding]:
        found = folder_findings(scratch.folder, "scratch server")
        with scratch.connect() as conn:
            found += _missing_rights(
                conn, scratch.user, "restore tests", "DATABASE ADMIN", "INIFILE ADMIN"
            )
        return found


def _missing_rights(conn: Connection, user: str, what: str, *names: str) -> list[Finding]:
    held = {
        row[0]
        for row in conn.query(
            "select privilege from effective_privileges where user_name = current_user"
            " and object_type = 'SYSTEMPRIVILEGE'"
        )
    }
    return [(False, f"{what} need: GRANT {n} TO {user}") for n in names if n not in held]


def folder_findings(folder: SharedFolder, where: str) -> list[Finding]:
    """HANA has no way to ask whether it sees a file, so the first backup shows that."""
    if problem := folder.problem():
        return [(False, f"{where}: {problem}")]
    found: list[Finding] = [(True, f"the shared folder {folder.local_dir} is writable here")]
    if folder.is_open_to_all():
        advice = "give it to the group of the server and run: chmod 2770"
        found.append((False, f"every user can look into {folder.local_dir}; {advice}"))
    return found


_SECRET = re.compile(r"passw|secret|credential|private|token", re.I)


def setting_statements(conn: Connection) -> Iterator[str]:
    for name, active in conn.query(
        "select database_name, active_status from m_databases where database_name <> ?"
        " order by database_name",
        SYSTEM_DATABASE,
    ):
        if not name.startswith(SCRATCH):
            stopped = " (stopped)" if active == "NO" else ""
            yield f'-- tenant{stopped}: CREATE DATABASE {name} SYSTEM USER PASSWORD "...";'
    rows = conn.query(
        "select distinct file_name, layer_name, case when layer_name = 'DATABASE'"
        " then database_name else '' end, section, key, value"
        " from sys_databases.m_inifile_contents where layer_name in ('SYSTEM', 'DATABASE')"
        " and file_name <> 'daemon.ini' order by 1, 2, 3, 4, 5"
    )
    for file, layer, tenant, section, key, value in rows:
        if tenant.startswith(SCRATCH):
            continue
        if _SECRET.search(key):
            yield f"-- left out, because it may be a secret: {file} {section} {key}"
            continue
        where = f"{text(file)}, '{layer}'" + (f", '{tenant}'" if tenant else "")
        yield (
            f"ALTER SYSTEM ALTER CONFIGURATION ({where})"
            f" SET ({text(section)}, {text(key)}) = {text(value or '')};"
        )
