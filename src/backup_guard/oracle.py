"""Oracle Database: one Data Pump export for each schema, imported with Data Pump.

In Oracle, the thing that holds an application's tables is a schema, so a schema is what the rest
of backup-guard calls a database. Each one is exported as it was at one point in time (a system
change number, SCN), and the rows of small tables are counted at that same point.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import logging
import re
import secrets as random_secrets
import time
import zlib
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from . import oracletools
from .config import Config, SourceConfig
from .crypto import open_file, open_unpacked
from .durations import parse_duration
from .engine import DatabaseExists, Engine, Finding, Loaded, Row
from .oracletools import (
    Connection,
    Endpoint,
    JobLog,
    OracleFailed,
    driver_version,
    quote,
    read_file,
    remove_files,
    remove_old_jobs,
    run_job,
    write_file,
)
from .secrets import mask
from .tools import ToolError

log = logging.getLogger(__name__)

ACCOUNTS_END = "-- backup-guard: all accounts written"
JOB_PREFIX = "BACKUP_GUARD_"

# Tables that Oracle makes for its own use inside a schema: logs of materialized views, parts of
# text indexes, and what is in the recycle bin.
_HELPERS = (
    r"""not regexp_like({name}, '^(I_MLOG\$_|MLOG\$_|RUPD\$_|I_SNAP\$_|DR[$#]|BIN\$|AQ\$)')"""
)

_TABLES = f"""
    select t.table_name,
           case when t.temporary = 'Y' or x.table_name is not null then 'N' else 'Y' end,
           coalesce(t.num_rows, (select sum(s.bytes) / 100 from dba_segments s
                    where s.owner = t.owner and s.segment_name = t.table_name), 0)
    from dba_tables t
    left join dba_external_tables x on x.owner = t.owner and x.table_name = t.table_name
    where t.owner = :owner and t.nested = 'NO' and t.secondary = 'N'
      and (t.iot_type is null or t.iot_type = 'IOT') and {_HELPERS.format(name="t.table_name")}
    order by 1
"""
_OBJECTS = f"""
    select lower(object_type), count(*) from dba_objects
    where owner = :owner and generated = 'N' and secondary = 'N'
      and object_type not in ('TABLE', 'LOB', 'TABLE SUBPARTITION', 'INDEX SUBPARTITION')
      and {_HELPERS.format(name="object_name")}
    group by object_type
"""
_CONSTRAINTS = f"""
    select count(*) from dba_constraints
    where owner = :owner and {_HELPERS.format(name="table_name")}
"""
# What would start to work in a copy, next to the original. The names are those of dba_objects.
_ACTIVE = {
    "job",
    "schedule",
    "program",
    "chain",
    "scheduler group",
    "credential",
    "file watcher",
    "destination",
    "database link",
}
_ACTIVE_PATHS = ["DB_LINK", "JOB", "PROCOBJ", "REFRESH_GROUP"]
# The export goes on to call the logs of materialized views by the name of the original schema.
_LOG_PATHS = ["MATERIALIZED_VIEW_LOG", "POST_TABLE_ACTION"]
# Data Pump makes some objects as the schema itself, which then needs the right to do so.
_NEEDED_RIGHTS = """alter session, create cluster, create dimension, create indextype,
    create materialized view, create operator, create procedure, create sequence, create synonym,
    create table, create trigger, create type, create view"""
# The password hash of the account belongs into globals.sql, if anywhere. Statistics are easily
# made again, while exporting them is slow, and lets some versions run in circles without an end.
_NOT_EXPORTED = ["USER", "PASSWORD_HISTORY", "STATISTICS"]
_ACCOUNT_PATHS = ["USER", "SYSTEM_GRANT", "ROLE_GRANT", "DEFAULT_ROLE", "TABLESPACE_QUOTA"]

_EXPORTED = re.compile(
    r"^\. \. (?:exported|imported) \"[^\"]+\"\.\"([^\"]+)\"(?::\S+)?"
    r"\s+[\d.]+ [KMGT]?B\s+(\d+) rows",
    re.M,
)
# A database from which Oracle's OLAP option was removed still tries to call it. No data is lost.
_OLAP_LEFTOVER = "DBMS_CUBE_EXP"
_NOTES = {
    "ORA-39173": "encrypted columns are in the backup in clear text",
    "ORA-39082": "",  # an object with a compilation error, handled on its own
}
_CHANGED = ("ORA-01466", "ORA-01555")  # worth a second try, from a newer point in time
_ATTEMPTS = 3
_SETTLED = 8.0  # seconds


def serious_errors(errors: list[str]) -> list[str]:
    serious = []
    for error in errors:
        if _OLAP_LEFTOVER in error:
            log.debug("  ignored: %s", error)
        elif error.startswith(tuple(_NOTES)):
            if note := _NOTES[error[:9]]:
                log.warning("  %s", note)
        else:
            serious.append(error)
    return serious


def _mark(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def _listed(items: list[str], limit: int = 5) -> str:
    return ", ".join(items[:limit]) + (" ..." if len(items) > limit else "")


def _in_list(values: list[str]) -> str:
    """For the filters of Data Pump, which take a piece of SQL."""
    return "IN ({})".format(", ".join("'{}'".format(v.replace("'", "''")) for v in values))


def list_tables(conn: Connection, schema: str) -> list[tuple[str, bool, int]]:
    """Name, whether its rows are exported, and roughly how many there are."""
    return [
        (name, kept == "Y", int(rows)) for name, kept, rows in conn.query(_TABLES, owner=schema)
    ]


def object_counts(conn: Connection, schema: str) -> dict[str, int]:
    found = {kind: int(count) for kind, count in conn.query(_OBJECTS, owner=schema)}
    found["constraint"] = int(conn.query(_CONSTRAINTS, owner=schema)[0][0])
    return dict(sorted(found.items()))


# ----------------------------------------------------------------------------- accounts


def _without_password(statement: str) -> str:
    """The same account, but locked, because it has no password any more."""
    text = re.sub(r"\s+IDENTIFIED BY VALUES '[^']*'", "", statement)
    if "IDENTIFIED " in text:  # by a directory service or by the operating system
        return text
    if "NO AUTHENTICATION" not in text:
        text = re.sub(r"(CREATE USER \"[^\"]+\")", r"\1 NO AUTHENTICATION", text, count=1)
    return text if "ACCOUNT LOCK" in text else text.rstrip() + "\n      ACCOUNT LOCK"


_HIDDEN = "Oracle 23 and newer show the hashes to SYS only"
_GONE = 31603  # ORA-31603: there is no such object


def _account_statements(conn: Connection, passwords: bool) -> Iterator[str]:
    lob = "select to_clob(dbms_metadata.{}) from dual"

    def ddl(kind: str, name: str) -> list[str]:
        call = lob.format("get_ddl(:kind, :name)")
        return _statements(conn.query(call, kind=kind, name=name)[0][0])

    def granted(kind: str, name: str) -> list[str]:
        try:
            call = lob.format("get_granted_ddl(:kind, :name)")
            return _statements(conn.query(call, kind=kind, name=name)[0][0])
        except OracleFailed as exc:
            if exc.code == 31608:  # there are none
                return []
            raise

    def names(sql: str) -> list[str]:
        return [row[0] for row in conn.query(sql)]

    profiles = names(
        "select distinct profile from dba_profiles"
        " where profile not in ('DEFAULT', 'ORA_STIG_PROFILE', 'ORA_CIS_PROFILE',"
        " 'ORA_MANDATORY_PROFILE') and common = 'NO' order by 1"
    )
    own = "oracle_maintained = 'N' and common = 'NO'"

    def present() -> tuple[list[str], list[str]]:
        return (
            names(f"select role from dba_roles where {own} order by 1"),  # noqa: S608
            names(f"select username from dba_users where {own} order by 1"),  # noqa: S608
        )

    roles, users = present()
    directories = names(
        "select directory_name from dba_directories d where origin_con_id ="
        " sys_context('USERENV', 'CON_ID') and not exists (select 1 from dba_objects o"
        " where o.object_type = 'DIRECTORY' and o.object_name = d.directory_name"
        " and o.oracle_maintained = 'Y') order by 1"
    )
    for kind, found in (("PROFILE", profiles), ("ROLE", roles), ("DIRECTORY", directories)):
        for name in found:
            yield from ddl(kind, name)
    hidden = 0
    for name in users:
        for statement in ddl("USER", name):
            if statement.lstrip().startswith("CREATE USER"):
                has_password = " IDENTIFIED " in re.sub(r"\s+", " ", statement)
                hidden += not has_password and "NO AUTHENTICATION" not in statement
                if not passwords or not has_password:
                    statement = _without_password(statement)
            yield statement
    if passwords and hidden and int(conn.raw.version.split(".")[0]) >= 23:
        log.warning("  globals.sql is without %d password(s): %s", hidden, _HIDDEN)
    for name in [*roles, *users]:
        for kind in ("SYSTEM_GRANT", "ROLE_GRANT"):
            yield from granted(kind, name)
    for name, space, limit in conn.query(
        "select q.username, q.tablespace_name, q.max_bytes from dba_ts_quotas q"
        " join dba_users u on u.username = q.username"
        " where u.oracle_maintained = 'N' and u.common = 'NO' and q.dropped = 'NO' order by 1, 2"
    ):
        size = "UNLIMITED" if limit < 0 else int(limit)
        yield f"ALTER USER {quote(name)} QUOTA {size} ON {quote(space)}"
    for name in users:
        yield from granted("DEFAULT_ROLE", name)
    # Rights on objects of a schema are in the export of that schema. These are the others.
    for grantee, privilege, owner, item, kind, option in conn.query(
        "select p.grantee, p.privilege, p.owner, p.table_name, p.type, p.grantable"
        " from dba_tab_privs p join dba_users o on o.username = p.owner"
        " where o.oracle_maintained = 'Y' and p.type <> 'USER' and p.table_name not like 'BIN$%'"
        " and p.grantee in"
        f" (select role from dba_roles where {own} union"  # noqa: S608
        f"  select username from dba_users where {own})"
        " order by 1, 3, 4, 2"
    ):
        what = (
            f"DIRECTORY {quote(item)}" if kind == "DIRECTORY" else f"{quote(owner)}.{quote(item)}"
        )
        more = " WITH GRANT OPTION" if option == "YES" else ""
        yield f"GRANT {privilege} ON {what} TO {quote(grantee)}{more}"
    if (roles, users) != present():
        raise OracleFailed("accounts were created or dropped meanwhile", _GONE)


def _statements(text: Any) -> list[str]:
    """dbms_metadata ends each statement with a semicolon at the end of a line."""
    plain = text.read() if hasattr(text, "read") else text or ""
    return [part.strip() for part in re.split(r";[ \t]*(?:\n|$)", plain) if part.strip()]


# ----------------------------------------------------------------------------- the engine


class Oracle(Engine):
    name = "oracle"
    title = "Oracle Database"
    load_tool = "Data Pump import"
    object_label = "indexes, constraints, code"
    oldest_scratch = (18,)
    restore_hint = (
        "Rights that the schema has on other schemas are in globals.sql, not in the export"
    )

    def source(self, source: SourceConfig) -> Endpoint:
        return oracletools.source_endpoint(source)

    def target(self, text: str, password_env: str | None = None) -> Endpoint:
        return oracletools.target_endpoint(text, password_env)

    def version(self, server: Endpoint) -> tuple[tuple[int, ...], str]:
        with server.connect() as conn:
            text = conn.raw.version
        return (int(text.split(".")[0]),), text

    def identity(self, server: Endpoint) -> tuple[str, ...]:
        """The instance, not the pluggable database: a scratch database beside the original would
        share its memory and disks, and go down with it."""
        with server.connect() as conn:
            name, host = conn.query(
                "select sys_context('USERENV', 'DB_UNIQUE_NAME'),"
                " sys_context('USERENV', 'SERVER_HOST') from dual"
            )[0]
            try:
                dbid, cluster = conn.query(
                    "select d.dbid, i.parallel from v$database d cross join v$instance i"
                )[0]
            except OracleFailed:  # no right to look
                dbid, cluster = "", "NO"
        return str(name), str(dbid), "cluster" if cluster == "YES" else str(host)

    # -- backing up

    def check_client(self, server_version: tuple[int, ...]) -> str:
        if server_version < self.oldest_scratch:
            raise ToolError(f"{self.title} before {self.oldest_scratch[0]}c is not supported")
        return driver_version()

    def databases(self, server: Endpoint, exclude: list[str]) -> list[str]:
        with server.connect() as conn:
            rows = conn.query(
                "select username from dba_users u where oracle_maintained = 'N'"
                " and exists (select 1 from dba_objects o where o.owner = u.username"
                r" and o.object_name not like 'BACKUP\_GUARD\_%' escape '\')"
                " order by 1"
            )
        return [n for (n,) in rows if n not in exclude and not n.startswith("BACKUP_GUARD_RT_")]

    def dump_suffix(self, cfg: Config) -> str:
        return ".dmp.gz" if cfg.backup.compress else ".dmp"

    def dump_globals(self, server: Endpoint, out: Path, cfg: Config) -> None:
        passwords = cfg.backup.include_role_passwords
        with server.connect() as conn:
            conn.run(
                "begin dbms_metadata.set_transform_param("
                "dbms_metadata.session_transform, 'SQLTERMINATOR', true); end;"
            )
            statements = self._settled(lambda: list(_account_statements(conn, passwords)))
        with out.open("x", encoding="utf-8") as fh:
            fh.write("-- Accounts, roles and their rights, Oracle Database, by backup-guard\n")
            if not passwords:
                fh.write(
                    "-- Without passwords, so new accounts are locked. For each one you need:\n"
                    '--   ALTER USER "..." IDENTIFIED BY "..." ACCOUNT UNLOCK;\n'
                )
            # For SQL*Plus and SQLcl: an & in a name is no question.
            fh.write("SET DEFINE OFF\n")
            for statement in statements:
                fh.write(f"{statement};\n")
            fh.write(f"{ACCOUNTS_END}\n")

    @staticmethod
    def _settled(read: Callable[[], list[str]]) -> list[str]:
        """An account that is dropped while they are read must not spoil the backup."""
        for attempt in range(5):
            try:
                return read()
            except OracleFailed as exc:
                if exc.code != _GONE or attempt == 4:
                    raise ToolError(
                        f"cannot read the accounts: {exc}. The backup user needs "
                        "DATAPUMP_EXP_FULL_DATABASE; or set backup.include_globals to false"
                    ) from exc
                time.sleep(0.2)
        raise AssertionError("not reached")

    def dump_database(
        self, server: Endpoint, database: str, out: Path, cfg: Config
    ) -> dict[str, Any]:
        limit = parse_duration(cfg.backup.timeout).total_seconds()
        # The same name every time: after a crash, the next backup replaces the file on the server.
        # In a container the name of the host changes, but the backup folder is always the same.
        folder = cfg.backup.storage.resolve()
        mark = _mark(f"{folder}:{folder.stat().st_ino}:{database}")
        dump_name = f"backup_guard_{mark}.dmp"
        with server.connect() as conn:
            remove_old_jobs(conn, f"{JOB_PREFIX}{mark[:8].upper()}")
            if not conn.query("select 1 from dba_users where username = :name", name=database):
                raise ToolError(f"there is no schema {database} (names are usually in capitals)")
            before = list_tables(conn, database)
            objects = object_counts(conn, database)
            try:
                scn, errors, rows = self._export(server, conn, database, mark, dump_name, limit)
                if errors:
                    raise ToolError("; ".join(errors[:5])[:1500])
                info = self._compare(conn, database, before, objects, rows, scn, cfg)
                size = self._bring_home(server, conn, dump_name, out, int(cfg.backup.compress))
            finally:
                remove_files(server, dump_name, dump_name.replace(".dmp", ".log"))
            info["plain_size"] = size
            info["scn"] = scn
            info["settings"] = self._settings(conn, database)
        return info

    def _export(
        self,
        server: Endpoint,
        conn: Connection,
        schema: str,
        mark: str,
        dump_name: str,
        limit: float,
    ) -> tuple[int, list[str], dict[str, int]]:
        for attempt in range(1, _ATTEMPTS + 1):
            self._let_settle(conn, schema)
            scn = int(conn.query("select current_scn from v$database")[0][0])
            job_name = f"{JOB_PREFIX}{mark[:8].upper()}_{random_secrets.token_hex(3).upper()}"
            text = run_job(
                server,
                conn,
                "EXPORT",
                dump_name,
                job_name,
                [
                    ("metadata_filter", ("SCHEMA_EXPR", _in_list([schema]))),
                    ("metadata_filter", ("EXCLUDE_PATH_EXPR", _in_list(_NOT_EXPORTED))),
                    ("set_parameter", ("FLASHBACK_SCN", scn)),
                ],
                limit,
            )
            result = JobLog.parse(text)
            errors = serious_errors(result.errors)
            if not result.complete:
                errors.append("the log of the export has no end, so it is not complete")
            if attempt < _ATTEMPTS and any(code in e for e in errors for code in _CHANGED):
                # A table that was altered or created a moment ago cannot be read in the past.
                log.info("  %s: a table has just changed, trying again", schema)
                time.sleep(5 * attempt)
                continue
            break
        rows: dict[str, int] = {}
        for table, count in _EXPORTED.findall(text):  # one line for each partition
            rows[table] = rows.get(table, 0) + int(count)
        return scn, errors, rows

    @staticmethod
    def _let_settle(conn: Connection, schema: str) -> None:
        """The past of a table begins a few seconds after its last change of structure."""
        ago = conn.query(
            "select (sysdate - max(last_ddl_time)) * 86400 from dba_objects"
            " where owner = :owner and object_type like 'TABLE%'",
            owner=schema,
        )[0][0]
        if ago is not None and 0 <= ago < _SETTLED:
            time.sleep(_SETTLED - ago)

    def _compare(
        self,
        conn: Connection,
        schema: str,
        tables: list[tuple[str, bool, int]],
        objects: dict[str, int],
        rows: dict[str, int],
        scn: int,
        cfg: Config,
    ) -> dict[str, Any]:
        """What is in the export, after making sure that this is what the server has."""
        if tables != list_tables(conn, schema) and [t[0] for t in tables] != [
            t[0] for t in list_tables(conn, schema)
        ]:
            raise ToolError("tables were created or dropped during the export; run it again")
        if objects != object_counts(conn, schema):
            raise ToolError("objects were created or dropped during the export; run it again")
        if lost := [name for name, kept, _ in tables if kept and name not in rows]:
            raise ToolError(f"the export left out {len(lost)} table(s): {_listed(lost)}")
        limit = cfg.backup.count_rows_max
        for name, kept, estimate in tables:
            if not kept or not limit or estimate > limit:
                continue
            try:
                there = int(
                    conn.query(
                        f"select count(*) from {quote(schema)}.{quote(name)} as of scn :scn",  # noqa: S608
                        scn=scn,
                    )[0][0]
                )
            except OracleFailed as exc:  # the past is gone, or a policy hides it
                log.warning("  %s.%s could not be counted for comparison: %s", schema, name, exc)
                continue
            if there != rows[name]:
                raise ToolError(f"the export has {rows[name]} rows of {name}, the server {there}")
        without_rows = {name: 0 for name, kept, _ in tables if not kept}
        known = {name for name, _, _ in tables}
        rows = {name: count for name, count in rows.items() if name in known}
        return {
            "tables": len(tables),
            "table_rows": {**rows, **without_rows},
            "exact_counts": sorted(rows),
            "objects": objects,
        }

    def _bring_home(
        self, server: Endpoint, conn: Connection, name: str, out: Path, level: int
    ) -> int:
        with out.open("xb") as raw:
            if out.suffix == ".gz":
                with gzip.GzipFile(out.stem, "wb", level, raw) as packed:
                    return read_file(conn, server.directory, name, packed)
            return read_file(conn, server.directory, name, raw)

    @staticmethod
    def _settings(conn: Connection, schema: str) -> dict[str, str]:
        spaces = conn.query(
            "select distinct tablespace_name from dba_segments where owner = :owner"
            " union select default_tablespace from dba_users where username = :owner"
            " union select tablespace_name from dba_tables"
            " where owner = :owner and tablespace_name is not null and temporary = 'N'",
            owner=schema,
        )
        charset = conn.query(
            "select value from nls_database_parameters where parameter = 'NLS_CHARACTERSET'"
        )[0][0]
        return {"tablespaces": json.dumps(sorted(r[0] for r in spaces if r[0])), "charset": charset}

    # -- reading files

    def dump_problem(self, path: Path, entry: dict[str, Any]) -> str | None:
        size = 0
        try:
            with open_unpacked(path) as fh:
                while block := fh.read(4 * 1024 * 1024):
                    size += len(block)
        except (OSError, EOFError, zlib.error) as exc:
            return f"cannot be unpacked: {exc}"
        if size != entry.get("plain_size"):
            return f"holds {size} bytes instead of {entry.get('plain_size')}"
        return None

    def globals_problem(self, path: Path) -> str | None:
        with open_file(path) as fh:
            text = fh.read().decode().rstrip()
        return None if text.endswith(ACCOUNTS_END) else "is not complete"

    # -- restoring

    def create_database(self, server: Endpoint, name: str, settings: dict[str, str]) -> str:
        with server.connect() as conn:
            exists = conn.query("select 1 from dba_users where username = :name", name=name)
            if exists:
                if conn.query(
                    "select 1 from dba_objects where owner = :name fetch first 1 row only",
                    name=name,
                ):
                    raise DatabaseExists(name)
                note = "the account was there already, without any objects"
            else:
                conn.run(f"create user {quote(name)} no authentication account lock")
                note = "a locked account without a password"
            for space in self._spaces(conn, settings)[0]:
                conn.run(f"alter user {quote(name)} quota unlimited on {quote(space)}")
        return note

    @staticmethod
    def _spaces(conn: Connection, settings: dict[str, str]) -> tuple[set[str], dict[str, str]]:
        """The tablespaces to use here, and a replacement for each that does not exist here."""
        default = conn.query(
            "select property_value from database_properties"
            " where property_name = 'DEFAULT_PERMANENT_TABLESPACE'"
        )[0][0]
        here = {
            row[0]
            for row in conn.query(
                "select tablespace_name from dba_tablespaces where contents = 'PERMANENT'"
                " and tablespace_name not in ('SYSTEM', 'SYSAUX')"
            )
        }
        wanted = set(json.loads(settings.get("tablespaces", "[]")))
        return (wanted & here) | {default}, {space: default for space in wanted - here}

    def drop_database(self, server: Endpoint, name: str) -> None:
        with server.connect() as conn:
            if conn.query("select 1 from dba_users where username = :name", name=name):
                conn.run(f"drop user {quote(name)} cascade")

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
        original = entry["database"]
        copy = scratch or name != original
        mark = _mark(f"to:{name}")
        dump_name = f"backup_guard_{mark}.dmp"
        exclude = [*_ACCOUNT_PATHS] if copy or not keep_owners else ["USER"]
        if not keep_owners:
            exclude.append("OBJECT_GRANT")
        if copy:
            exclude += _ACTIVE_PATHS
        settings: list[tuple[str, tuple[Any, ...]]] = [
            # Types get new identifiers, or a copy beside the original would be refused.
            ("metadata_transform", ("OID", 0)),
        ]
        if name != original:
            settings.append(("metadata_remap", ("REMAP_SCHEMA", original, name)))
            exclude += _LOG_PATHS
        with server.connect() as conn:
            remove_old_jobs(conn, f"{JOB_PREFIX}{mark[:8].upper()}")
            for old, new in self._spaces(conn, entry.get("settings") or {})[1].items():
                settings.append(("metadata_remap", ("REMAP_TABLESPACE", old, new)))
            settings.append(("metadata_filter", ("EXCLUDE_PATH_EXPR", _in_list(exclude))))
            if copy:  # it has none of its own
                conn.run(f"grant {_NEEDED_RIGHTS} to {quote(name)}")
            try:
                with open_unpacked(path) as fh:
                    write_file(conn, server.directory, dump_name, fh)
                text = run_job(
                    server,
                    conn,
                    "IMPORT",
                    dump_name,
                    f"{JOB_PREFIX}{mark[:8].upper()}_{random_secrets.token_hex(3).upper()}",
                    settings,
                    timeout,
                )
            finally:
                remove_files(server, dump_name, dump_name.replace(".dmp", ".log"))
                if copy:
                    self._take_back_rights(server, name)
            if name != original:
                self._drop_logs(conn, name)
            return self._judge(conn, text, name, entry, copy, scratch)

    @staticmethod
    def _take_back_rights(server: Endpoint, name: str) -> None:
        try:
            with server.connect() as conn:
                conn.run(f"revoke {_NEEDED_RIGHTS} from {quote(name)}")
        except OracleFailed as exc:
            log.warning("  revoke the rights of %s yourself: %s", name, exc)

    @staticmethod
    def _drop_logs(conn: Connection, name: str) -> None:
        """Their tables arrived as ordinary ones, which nothing in the copy would ever use."""
        for (table,) in conn.query(
            r"select table_name from dba_tables where owner = :owner"
            r" and regexp_like(table_name, '^(MLOG|RUPD)\$_')"
            r" and not exists (select 1 from dba_mview_logs l where l.log_owner = owner"
            r" and l.log_table = table_name)",
            owner=name,
        ):
            conn.run(f"drop table {quote(name)}.{quote(table)} purge")

    def _judge(
        self,
        conn: Connection,
        text: str,
        name: str,
        entry: dict[str, Any],
        copy: bool,
        scratch: bool,
    ) -> Loaded:
        """Sort the errors in the log of an import.

        A foreign key may point into another schema, which a scratch server does not have. That is
        no fault of the backup, so a restore test only mentions it.
        """
        result = JobLog.parse(text)
        errors, without = [], []
        for error in serious_errors(result.errors):
            if scratch and re.match(r"ORA-39083: .*REF_CONSTRAINT.* ORA-00942", error):
                without.append(error)
            else:
                errors.append(error)
        if not result.complete:
            errors.append("the log of the import has no end, so it is not complete")
        if errors:
            more = f" (and {len(errors) - 5} more errors)" if len(errors) > 5 else ""
            raise ToolError("; ".join(errors[:5])[:1500] + more, text)
        notes = []
        left_out: dict[str, int] = {}
        if without:
            left_out["constraint"] = len(without)
            notes.append(f"{len(without)} foreign key(s) into other schemas not tested")
        if copy:
            active = {k: n for k, n in (entry.get("objects") or {}).items() if k in _ACTIVE}
            left_out |= active
            if active:
                listed = ", ".join(f"{n} {k}" for k, n in active.items())
                notes.append(f"left out of this copy, because they would start to work: {listed}")
        if broken := conn.query(
            "select distinct object_name from dba_objects where owner = :owner"
            " and status = 'INVALID' and object_type not in ('SYNONYM', 'MATERIALIZED VIEW')"
            " order by 1",
            owner=name,
        ):
            names = [row[0] for row in broken]
            notes.append(f"{len(names)} object(s) do not compile here: {_listed(names)}")
        if name != entry["database"]:
            still = conn.query(
                "select distinct name from dba_dependencies where owner = :owner"
                " and referenced_owner = :original order by 1",
                owner=name,
                original=entry["database"],
            )
            if still and not scratch:
                names = [row[0] for row in still]
                notes.append(f"code that still uses {entry['database']}: {_listed(names)}")
        return Loaded(note="; ".join(notes), left_out=left_out)

    # -- looking into a restored schema

    def tables(self, server: Endpoint, name: str) -> set[str]:
        with server.connect() as conn:
            return {table for table, _, _ in list_tables(conn, name)}

    @contextmanager
    def row_counter(self, server: Endpoint, name: str) -> Iterator[Callable[[str], int]]:
        with server.connect() as conn:
            yield lambda table: int(
                conn.query(f"select count(*) from {quote(name)}.{quote(table)}")[0][0]  # noqa: S608
            )

    def objects(self, server: Endpoint, name: str) -> dict[str, int]:
        with server.connect() as conn:
            return object_counts(conn, name)

    def fetch_one(self, server: Endpoint, name: str, sql: str) -> Row | None:
        with server.connect() as conn:
            conn.run(f"alter session set current_schema = {quote(name)}")
            rows = conn.query(sql.strip().rstrip(";"))
        return rows[0] if rows else None

    def analyze(self, server: Endpoint, name: str) -> None:
        """New statistics for the optimizer, because they are not in the export."""
        try:
            with server.connect() as conn:
                conn.run("begin dbms_stats.gather_schema_stats(:name); end;", name=quote(name))
        except OracleFailed as exc:
            log.warning("run dbms_stats.gather_schema_stats for %s yourself: %s", name, exc)

    # -- doctor

    def tool_findings(self, cfg: Config) -> list[Finding]:
        try:
            return [(True, f"{driver_version()} found; no Oracle software is needed")]
        except ToolError as exc:
            return [(False, str(exc))]

    @staticmethod
    def _directory_finding(server: Endpoint, conn: Connection, where: str) -> Finding:
        """Write a small file through the directory object, read it back and delete it."""
        name = f"backup_guard_{random_secrets.token_hex(8)}.tmp"
        try:
            write_file(conn, server.directory, name, io.BytesIO(b"test"))
            back = io.BytesIO()
            read_file(conn, server.directory, name, back)
            works = back.getvalue() == b"test"
        except ToolError as exc:
            return False, f"directory {server.directory} of the {where}: {exc}"
        finally:
            remove_files(server, name)
        return works, f"files can pass through directory {server.directory} of the {where}"

    @staticmethod
    def _has_role(conn: Connection, *names: str) -> bool:
        held = {row[0] for row in conn.query("select role from session_roles")}
        return bool(held & {*names, "DBA"})

    def source_findings(self, cfg: Config) -> list[Finding]:
        source = self.source(cfg.source)
        try:
            version, text = self.version(source)
        except Exception as exc:
            return [(False, f"cannot connect to source: {mask(str(exc)).strip()}")]
        found: list[Finding] = [(True, f"source {source.describe()} is {self.title} {text}")]
        try:
            self.check_client(version)
        except ToolError as exc:
            found.append((False, str(exc)))
        with source.connect() as conn:
            if not self._has_role(conn, "DATAPUMP_EXP_FULL_DATABASE", "EXP_FULL_DATABASE"):
                text = f"GRANT DATAPUMP_EXP_FULL_DATABASE TO {cfg.source.user}"
                return [*found, (False, f"exports of other schemas need: {text}")]
            found.append(self._directory_finding(source, conn, "source"))
            if cfg.backup.include_role_passwords and version >= (23,):
                found.append((False, f"backup.include_role_passwords has no effect: {_HIDDEN}"))
            where = conn.query("select sys_context('USERENV', 'CON_NAME') from dual")[0][0]
            if where == "CDB$ROOT":
                text = "is the container database; use the service of a pluggable database"
                return [*found, (False, f"{cfg.source.service} {text}")]
            names = cfg.source.databases
            if names == "all":
                names = self.databases(source, cfg.source.exclude)
            found.append((bool(names), f"{len(names)} schema(s) to back up: {_listed(names)}"))
        return found

    def scratch_findings(self, source: Endpoint, scratch: Endpoint) -> list[Finding]:
        sql = "select value from nls_database_parameters where parameter = 'NLS_CHARACTERSET'"
        found: list[Finding] = []
        with scratch.connect() as conn:
            if not self._has_role(conn, "DATAPUMP_IMP_FULL_DATABASE", "IMP_FULL_DATABASE"):
                text = f"GRANT DATAPUMP_IMP_FULL_DATABASE TO {scratch.user}"
                found.append((False, f"imports on the scratch server need: {text}"))
            found.append(self._directory_finding(scratch, conn, "scratch server"))
            there = conn.query(sql)[0][0]
        with source.connect() as conn:
            here = conn.query(sql)[0][0]
        if here != there and there != "AL32UTF8":
            text = f"the scratch server uses the character set {there}, the source {here}"
            found.append((False, f"{text}; characters may get lost in restore tests"))
        return found
