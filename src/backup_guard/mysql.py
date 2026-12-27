"""MySQL and MariaDB: mysqldump or mariadb-dump for each database, loaded with mysql or mariadb."""

from __future__ import annotations

import gzip
import io
import logging
import random
import re
import shutil
import threading
import time
import zlib
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from datetime import timedelta
from pathlib import Path
from typing import IO, Any

from . import mysqltools
from .binlog import BinlogError, Mark, Position
from .binlog_stream import created, look_at, mark_here, server_position
from .config import Config, SourceConfig
from .crypto import open_file, open_unpacked
from .durations import human_duration, parse_duration
from .engine import DatabaseExists, Engine, Finding, Loaded, Row
from .manifest import iso
from .mysqldump import DumpScanner, Rewriter, only_views, position_line
from .mysqltools import (
    SYSTEM_DATABASES,
    Endpoint,
    error_text,
    find_program,
    no_limit,
    older,
    parse_version,
    program,
    program_version,
    query,
    quote,
    utc_now,
)
from .secrets import mask
from .tools import ToolError

log = logging.getLogger(__name__)

ACCOUNTS_END = b"-- backup-guard: all accounts written"
_TABLE_TYPES = ("BASE TABLE", "SYSTEM VERSIONED")  # the second one is MariaDB only
_TRANSACTIONAL = ("InnoDB", "ROCKSDB", "TokuDB", "ndbcluster")

# Counted before the dump and after a restore. All take the name of the database once.
_OBJECTS = {
    "views": "select count(*) from information_schema.views where table_schema = %s",
    "columns": "select count(*) from information_schema.columns c"
    " join information_schema.tables t using (table_schema, table_name)"
    " where t.table_type in ('BASE TABLE', 'SYSTEM VERSIONED') and c.table_schema = %s",
    "indexes": "select count(distinct table_name, index_name) from information_schema.statistics"
    " where table_schema = %s",
    "constraints": "select count(*) from information_schema.table_constraints"
    " where table_schema = %s",
    "partitions": "select count(*) from information_schema.partitions"
    " where partition_name is not null and table_schema = %s",
    "triggers": "select count(*) from information_schema.triggers where trigger_schema = %s",
    "events": "select count(*) from information_schema.events where event_schema = %s",
    "functions and procedures": "select count(*) from information_schema.routines"
    " where routine_schema = %s",
    "sequences": "select count(*) from information_schema.tables"
    " where table_type = 'SEQUENCE' and table_schema = %s",
}
# The dump programs write these with 6 significant digits, although 4 bytes can hold up to 9.
_FLOATS = (
    "select table_name, column_name from information_schema.columns c"
    " join information_schema.tables t using (table_schema, table_name)"
    " where c.data_type = 'float' and t.table_type = 'BASE TABLE' and c.table_schema = %s"
    " order by 1, 2"
)
_WITHOUT_KEY = (
    "select t.table_name from information_schema.tables t where t.table_schema = %s"
    " and t.table_type = 'BASE TABLE' and not exists (select 1 from"
    " information_schema.table_constraints c where c.table_schema = t.table_schema"
    " and c.table_name = t.table_name and c.constraint_type in ('PRIMARY KEY', 'UNIQUE'))"
)
_SKIPPED_BY = {
    "--skip-triggers": "triggers",
    "--skip-events": "events",
    "--skip-routines": "functions and procedures",
    "--ignore-views": "views",
}


# ----------------------------------------------------------------------------- looking around


def list_tables(conn: Any, database: str) -> list[tuple[str, str, int]]:
    """Name, storage engine and estimated number of rows."""
    return [
        (name, engine or "", int(rows or 0))
        for name, engine, rows in query(
            conn,
            "select table_name, engine, table_rows from information_schema.tables"
            " where table_schema = %s and table_type in %s order by table_name",
            database,
            _TABLE_TYPES,
        )
    ]


def _count(conn: Any, table: str) -> int:
    return int(query(conn, f"select count(*) from {quote(table)}")[0][0])  # noqa: S608


_NAMES = (
    "select table_name from information_schema.tables where table_schema = %s"
    " union select routine_name from information_schema.routines where routine_schema = %s"
    " union select trigger_name from information_schema.triggers where trigger_schema = %s"
    " union select event_name from information_schema.events where event_schema = %s"
)


def lost_name(conn: Any, client: tuple[int, int], names: Iterable[str]) -> str | None:
    """Why the programs cannot use one of these names on this server.

    The programs of MySQL 8.0 and later introduce themselves with a character set that older
    servers do not know. These then take their own default for it, which is often latin1, and read
    names in the statements of the programs wrong. Values and definitions are not affected.
    """
    if client < (8, 0) or not older(conn, 8):
        return None
    odd = next((name for name in names if not name.isascii()), None)
    used = query(
        conn,
        "select @@global.character_set_client, @@global.character_set_connection,"
        " @@global.character_set_results",
    )[0]
    charset = next((name for name in used if not str(name).startswith("utf8")), None)
    if odd is None or charset is None:
        return None
    return (
        f"the server would read the name {odd!r} as {charset}, because the programs of MySQL "
        f"{client[0]}.{client[1]} are too new for it; use those of MySQL 5.7"
    )


def names_in(conn: Any, database: str) -> list[str]:
    return [database, *(name for (name,) in query(conn, _NAMES, *[database] * 4))]


def _seconds(duration: str) -> float:
    return parse_duration(duration).total_seconds()


def object_counts(conn: Any, database: str) -> dict[str, int]:
    return {kind: int(query(conn, sql, database)[0][0]) for kind, sql in _OBJECTS.items()}


def _lock_timeout(cfg: Config) -> str:
    """Give up when a table stays locked by someone else this long."""
    return f"set session lock_wait_timeout = {max(1, int(_seconds(cfg.backup.lock_timeout)))}"


_ROUTINE_RIGHTS = {
    "SHOW_ROUTINE",
    "SHOW CREATE ROUTINE",
    "CREATE ROUTINE",
    "ALTER ROUTINE",
    "EXECUTE",
}


_GRANT = re.compile(
    r"(GRANT|REVOKE) (.+?) ON (?:TABLE )?(\*|`(?:[^`]|``)+`)\.(\*|`(?:[^`]|``)+`) (?:TO|FROM) "
)
_NEEDED = {"SELECT", "SHOW VIEW", "TRIGGER", "EVENT"}


def missing_rights(grants: list[str], database: str, args: list[str]) -> list[str]:
    """Rights without which parts of the database would be missing from the dump.

    Without some of them, the server does not refuse anything: it hides triggers, events or
    procedures, and the dump looks complete. That must not be found out during a restore.
    """
    held: set[str] = set()
    sees_routines = False
    for grant in grants:
        match = _GRANT.match(grant)
        if not match:
            continue
        action, listed, where, table = match.groups()
        rights = {r.strip() for r in re.sub(r"\([^)]*\)", "", listed).split(",")}
        if "ALL PRIVILEGES" in rights:
            rights |= _NEEDED | _ROUTINE_RIGHTS
        everywhere = where == table == "*"
        if not everywhere and not (table == "*" and _covers(where, database)):
            # How MariaDB before 11.3 lets someone read every procedure.
            sees_routines |= where == "`mysql`" and table in ("*", "`proc`") and "SELECT" in rights
        elif action == "REVOKE":  # MySQL can take a right back for one database
            held -= rights
        else:
            held |= rights
            sees_routines |= bool(rights & _ROUTINE_RIGHTS) or (everywhere and "SELECT" in rights)
    needed = set(_NEEDED)
    needed -= {"TRIGGER"} if "--skip-triggers" in args else set()
    needed -= {"EVENT"} if "--skip-events" in args else set()
    missing = sorted(needed - held)
    if not sees_routines and "--skip-routines" not in args:
        missing.append("SELECT ON *.* (to see functions and procedures)")
    return missing


def _grants(conn: Any) -> list[str]:
    grants = [row[0] for row in query(conn, "show grants")]
    if older(conn, 8):  # no roles yet
        return grants
    roles = query(conn, "select current_role()")[0][0]
    if roles and "@" in roles:  # MySQL lists what a role may do only when asked
        grants += [row[0] for row in query(conn, f"show grants for current_user() using {roles}")]
    return grants


def rights_everywhere(grants: list[str]) -> set[str]:
    """What an account may do ON *.*."""
    held: set[str] = set()
    for grant in grants:
        match = _GRANT.match(grant)
        if match and match[1] == "GRANT" and match[3] == match[4] == "*":
            held |= {right.strip() for right in match[2].split(",")}
    return held


def _covers(pattern: str, database: str) -> bool:
    """In a grant, % and _ are wildcards, unless there is a backslash in front of them."""
    text = pattern[1:-1].replace("``", "`")
    regex = "".join(
        {"%": ".*", "_": "."}.get(part, re.escape(part[-1]))
        for part in re.findall(r"\\.|.", text, re.S)
    )
    return re.fullmatch(regex, database, re.S | re.I) is not None


# ----------------------------------------------------------------------------- files


@contextmanager
def _open_dump(path: Path) -> Iterator[IO[bytes]]:
    with open_unpacked(path) as fh:
        yield io.BufferedReader(fh, 1024 * 1024)


@contextmanager
def _new_dump(path: Path, level: int) -> Iterator[IO[bytes]]:
    with path.open("xb") as raw:
        if path.suffix == ".gz":
            with gzip.GzipFile(path.stem, "wb", level, raw) as packed:
                with io.BufferedWriter(packed, 1024 * 1024) as fh:
                    yield fh
        else:
            yield raw


# ----------------------------------------------------------------------------- accounts


def _without_password(statement: str) -> str:
    """The same account, but locked, because it has no password any more."""
    text = re.sub(r" AS (?:'(?:[^'\\]|\\.|'')*'|0x[0-9A-Fa-f]*)", "", statement)
    text = re.sub(r" IDENTIFIED BY PASSWORD '[^']*'", "", text)
    text = re.sub(r" USING '(?:[^'\\]|\\.|'')*'", "", text)
    text = text.replace(" ACCOUNT UNLOCK", "")
    return text if " ACCOUNT LOCK" in text else text + " ACCOUNT LOCK"


# What the servers answer when they are asked about an account that does not exist.
_NO_SUCH_ACCOUNT = (1133, 1141, 1396)


def _accounts(conn: Any) -> set[tuple]:
    return set(query(conn, "select user, host from mysql.user"))


def all_accounts(conn: Any, mariadb: bool, passwords: bool, attempts: int = 10) -> list[str]:
    """The statements that create all accounts and give them their rights.

    Accounts are read one after the other. When one is dropped meanwhile, what was read so far may
    still speak of it, so everything is read again.
    """
    for attempt in range(1, attempts + 1):
        before = _accounts(conn)
        try:
            statements = list(_account_statements(conn, mariadb, passwords))
        except mysql_errors() as exc:
            if exc.args[0] not in _NO_SUCH_ACCOUNT or not before - _accounts(conn):
                raise
        else:
            if not before - _accounts(conn):
                return statements
        log.info("  an account was dropped while they were read, starting again")
        time.sleep(0.1 * attempt)
    raise ToolError("cannot read the accounts: some are dropped all the time")


def _account_statements(conn: Any, mariadb: bool, passwords: bool) -> Iterator[str]:
    def show(sql: str) -> list[str]:
        return [row[0] for row in query(conn, sql)]

    if mariadb:
        accounts = query(conn, "select user, host, is_role from mysql.user order by user, host")
        roles = [user for user, _, is_role in accounts if is_role == "Y"]
        users = [
            f"{quote(user)}@{quote(host)}"
            for user, host, is_role in accounts
            if is_role != "Y" and user != "mariadb.sys"
        ]
        for role in roles:
            yield f"CREATE ROLE IF NOT EXISTS {quote(role)}"
    elif older(conn, 5, 7, 6):
        yield from _old_account_statements(conn, passwords)
        return
    else:
        if not older(conn, 8, 0, 17):
            query(conn, "set session print_identified_with_as_hex = on")
        roles = []
        users = [
            f"{quote(user)}@{quote(host)}"
            for user, host in query(conn, "select user, host from mysql.user order by user, host")
            if not user.startswith("mysql.")
        ]
    for user in users:
        for statement in show(f"show create user {user}"):
            statement = statement if passwords else _without_password(statement)
            # The roles do not exist yet at this point; they are set at the end.
            statement = re.sub(r" DEFAULT ROLE (?:`(?:[^`]|``)*`@`(?:[^`]|``)*`,?)+", "", statement)
            yield statement.replace("CREATE USER ", "CREATE USER IF NOT EXISTS ", 1)
    # After all accounts: a role has to exist before it can be granted.
    for account in [*map(quote, roles), *users]:
        for statement in show(f"show grants for {account}"):
            yield (
                statement
                if passwords
                else re.sub(
                    r" IDENTIFIED (?:BY PASSWORD '[^']*'|VIA .*?(?= WITH | REQUIRE |$))",
                    "",
                    statement,
                )
            )
    if not mariadb and not older(conn, 8):
        for user, host, role_user, role_host in query(
            conn, "select user, host, default_role_user, default_role_host from mysql.default_roles"
        ):
            role = f"{quote(role_user)}@{quote(role_host)}"
            yield f"ALTER USER {quote(user)}@{quote(host)} DEFAULT ROLE {role}"


# The form of a password's hash, but of no password.
_NO_PASSWORD = "*" + "0" * 40
_NATIVE = ("", "mysql_native_password", "mysql_old_password")


def _old_account_statements(conn: Any, passwords: bool) -> Iterator[str]:
    """MySQL 5.5 and 5.6 cannot show how an account was created, nor can they lock one.

    Without its password, an account gets one that nobody knows.
    """
    accounts = query(
        conn,
        "select user, host, plugin, password, authentication_string from mysql.user"
        " order by user, host",
    )
    names = []
    for user, host, plugin, hashed, text in accounts:
        names.append(f"{quote(user)}@{quote(host)}")
        if not passwords:
            how = f" identified by password '{_NO_PASSWORD}'"
        elif (plugin or "") not in _NATIVE:
            how = f" identified with {quote(plugin)} as {conn.escape(text or '')}"
        else:
            how = f" identified by password {conn.escape(hashed)}" if hashed else ""
        yield f"CREATE USER {names[-1]}{how}"
    for name in names:
        for (statement,) in query(conn, f"show grants for {name}"):
            yield re.sub(r" IDENTIFIED (?:BY PASSWORD|WITH) (?:'[^']*'|<secret>)", "", statement)


# ----------------------------------------------------------------------------- read locks

LOCK_WITHIN = 1.0
LOCK_ATTEMPTS = 30
LOCK_HELD = 2.0  # seconds at most, for a program that has to connect meanwhile


def lock_pause(attempt: int) -> float:
    """Long enough for the others to go on, and never the same."""
    return 0.5 + random.random() * min(attempt, 5)  # noqa: S311


def read_lock(conn: Any) -> None:
    """Stop all writes, which reading a position takes. Nobody waits for it longer than a second.

    A read lock waits for statements that are running, and new ones wait for it. When a running one
    needs a row that such a new one would release, everything stands still. So it gives up after a
    second, lets the others go on, and tries again. Raises the server's error in the end.

    Other statements that seem to do the same, such as FLUSH LOCAL TABLES, leave the tables blocked
    when they are stopped. Do not use them.
    """
    query(conn, f"set session lock_wait_timeout = {int(LOCK_WITHIN)}")
    for attempt in range(LOCK_ATTEMPTS):
        try:
            query(conn, "flush tables with read lock")
            return
        except mysql_errors() as exc:
            if exc.args[0] != 1205 or attempt == LOCK_ATTEMPTS - 1:
                raise
        log.debug("no read lock at attempt %d", attempt + 1)
        time.sleep(lock_pause(attempt))


class Held:
    """A read lock that ends by itself, whatever happens to the one who needs it."""

    def __init__(self, conn: Any) -> None:
        self.position = server_position(conn)
        self.too_long = False
        self._conn = conn
        self._one = threading.Lock()  # a connection is for one thread at a time
        self._released = False
        self._timer = threading.Timer(LOCK_HELD, self._give_up)
        self._timer.daemon = True
        self._timer.start()

    def _give_up(self) -> None:
        try:
            self.release(too_long=True)
        except mysql_errors() as exc:  # the connection is gone, and the lock with it
            log.debug("giving up a read lock: %s", exc)

    def release(self, too_long: bool = False) -> None:
        self._timer.cancel()
        with self._one:
            if not self._released:
                self._released, self.too_long = True, too_long
                query(self._conn, "unlock tables")


class _HeldTooLong(ToolError):
    """The dump had not begun to read when the lock had to go."""


# ----------------------------------------------------------------------------- the engine

_FUNCTION_REFUSED = (
    "this server refuses a stored function that the original server allowed. Start it with "
    "--skip-log-bin, which suits a scratch server, or set log_bin_trust_function_creators = 1"
)


NO_BLOCK_DDL = "backup.block_ddl needs MySQL 8.0 or newer; this server cannot do that"


class MySQL(Engine):
    object_label = "columns, indexes, views, code"

    def __init__(self, mariadb: bool = False) -> None:
        self.mariadb = mariadb
        self.name = self.load_tool = "mariadb" if mariadb else "mysql"
        self.title = "MariaDB" if mariadb else "MySQL"
        self.oldest_scratch = (10, 6) if mariadb else (5, 5)
        self.restore_hint = (
            "Views and stored code belong to users that may not exist here, or may not use the new "
            "database: run globals.sql first, or use --no-owner"
        )
        # Where the server was in its binary log when the run began, if that is received.
        self._mark: Mark | None = None

    def source(self, source: SourceConfig) -> Endpoint:
        return mysqltools.source_endpoint(source)

    def target(self, text: str, password_env: str | None = None) -> Endpoint:
        return mysqltools.target_endpoint(text, password_env, self.mariadb)

    def version(self, server: Endpoint) -> tuple[tuple[int, ...], str]:
        with server.connect() as conn:
            text = query(conn, "select version()")[0][0]
        if ("MariaDB" in text) != self.mariadb:
            raise ToolError(
                f"this server is {text}, not {self.title}; source.engine has to be "
                f"{'mysql' if self.mariadb else 'mariadb'}"
            )
        return parse_version(text), text

    def identity(self, server: Endpoint) -> tuple[str, int]:
        """A name and the time of the server's start."""
        with server.connect() as conn:
            if self.mariadb or older(conn, 5, 6):  # they have no identifier
                name = "|".join(
                    map(str, query(conn, "select @@hostname, @@port, @@datadir, @@pid_file")[0])
                )
            else:
                name = query(conn, "select @@server_uuid")[0][0]
            now = query(conn, "select unix_timestamp()")[0][0]
            uptime = query(conn, "show global status like 'Uptime'")[0][1]
        return name, int(now) - int(uptime)

    def same_server(self, one: tuple[str, int], other: tuple[str, int]) -> bool:
        if "|" not in one[0]:
            return one[0] == other[0]
        return one[0] == other[0] and abs(one[1] - other[1]) <= 2  # both are whole seconds

    # -- backing up

    def check_client(self, server_version: tuple[int, ...]) -> str:
        if server_version < self.oldest_scratch:
            oldest = ".".join(map(str, self.oldest_scratch))
            raise ToolError(f"{self.title} before {oldest} is not supported")
        path = find_program("dump", self.mariadb)
        client = program_version(path, self.mariadb)
        text = ".".join(map(str, client))
        if client < server_version:
            wanted = ".".join(map(str, server_version))
            raise ToolError(
                f"{Path(path).name} {text} is older than the {self.title} {wanted} server; "
                f"use client programs of version {wanted} or newer"
            )
        return text

    def begin_run(self, server: Endpoint, cfg: Config) -> dict[str, Any]:
        """The position in the binary log from which this backup can go on."""
        if not cfg.binlog:
            return {}
        try:
            with server.connect() as conn:
                every = [n for (n,) in query(conn, "show databases")]
                ignore_case = query(conn, "select @@lower_case_table_names")[0][0] != 0
                self._mark = mark_here(cfg.source, conn)
                more = {}
                if older(conn, 8) and not older(conn, 5, 6, 6):  # newer ones say it in the log
                    explicit = query(conn, "select @@global.explicit_defaults_for_timestamp")
                    more["explicit_timestamps"] = bool(explicit[0][0])
        except (BinlogError, mysql_errors()) as exc:
            why = explain(exc) if isinstance(exc, mysql_errors()) else str(exc)
            log.warning("no recovery to any moment from this backup: %s", why)
            return {}
        wanted = cfg.source.databases
        others = [n for n in every if n not in wanted] if wanted != "all" else cfg.source.exclude
        return {
            "binlog": {
                **self._mark.dump(),
                **more,
                "ignore_case": ignore_case,
                "all_databases": wanted == "all",
                "left_out": sorted(set(others) - set(SYSTEM_DATABASES)),
            }
        }

    def databases(self, server: Endpoint, exclude: list[str]) -> list[str]:
        with server.connect() as conn:
            rows = query(conn, "select schema_name from information_schema.schemata order by 1")
        return [n for (n,) in rows if n.lower() not in SYSTEM_DATABASES and n not in exclude]

    def dump_suffix(self, cfg: Config) -> str:
        return ".sql.gz" if cfg.backup.compress else ".sql"

    def dump_globals(self, server: Endpoint, out: Path, cfg: Config) -> None:
        passwords = cfg.backup.include_role_passwords
        try:
            with server.connect() as conn, out.open("x", encoding="utf-8") as fh:
                fh.write(f"-- Accounts and their rights, {self.title}, by backup-guard\n")
                if not passwords:
                    fh.write(
                        "-- Without passwords, so new accounts are locked. For each one you need:\n"
                        "--   ALTER USER ... IDENTIFIED BY '...' ACCOUNT UNLOCK;\n"
                    )
                for statement in all_accounts(conn, self.mariadb, passwords):
                    fh.write(f"{statement};\n")
                fh.write(ACCOUNTS_END.decode() + "\n")
        except mysql_errors() as exc:
            raise ToolError(
                f"cannot read the accounts: {explain(exc)}. The backup user needs SELECT on "
                "mysql.*; or set backup.include_globals to false"
            ) from exc

    def _dump_command(self, database: str, cfg: Config) -> list[str]:
        path = find_program("dump", self.mariadb)
        options = [
            "--single-transaction",
            "--quick",
            "--triggers",
            "--routines",
            "--events",
            "--hex-blob",
            "--no-tablespaces",
            # Loading a dump by hand into the wrong database must fail, not replace its tables.
            "--skip-add-drop-table",
            "--default-character-set=utf8mb4",
            "--max-allowed-packet=1G",
        ]
        if self.mariadb:
            if self._mark:  # it knows the position of its snapshot, and needs no lock for that
                options.append("--master-data=2")
            options.append("--max-statement-time=0")
        else:
            options.append("--set-gtid-purged=OFF")
            version = program_version(path, self.mariadb)
            if version >= (8, 0):
                options.append("--column-statistics=0")
            if version >= (8, 4):  # older ones have no such option
                limits = _lock_timeout(cfg) + no_limit(self.mariadb).replace("set session", ",")
                options.append(f"--init-command={limits}")
        return [path, *options, *self._dump_args(database, cfg), "--", database]

    @staticmethod
    def _dump_args(database: str, cfg: Config) -> list[str]:
        """The user's own arguments. Tables may be given without the name of the database."""
        args = []
        for arg in cfg.backup.mysqldump_args:
            option, _, value = arg.partition("=")
            if option in ("--ignore-table", "--ignore-table-data") and "." not in value:
                arg = f"{option}={database}.{value}"
            args.append(arg)
        return args

    def dump_database(
        self, server: Endpoint, database: str, out: Path, cfg: Config
    ) -> dict[str, Any]:
        with server.connect(database) as conn:
            query(conn, _lock_timeout(cfg))
            if cfg.backup.block_ddl:
                self._block_ddl(conn)
            client = program_version(find_program("dump", self.mariadb), self.mariadb)
            if problem := lost_name(conn, client, names_in(conn, database)):
                raise ToolError(problem)
            args = cfg.backup.mysqldump_args
            if missing := missing_rights(_grants(conn), database, args):
                raise ToolError(
                    f"{server.user} has no right to {', '.join(missing)}: parts of the database "
                    "would be missing from the backup"
                )
            if not self.mariadb and not older(conn, 8):  # estimates may be a day old otherwise
                query(conn, "set session information_schema_stats_expiry = 0")
            tables = list_tables(conn, database)
            before = object_counts(conn, database)
            counted = self._count_source(conn, tables, cfg)
            scanner, seen = self._write_dump_in_peace(server, database, out, cfg, conn)
            after = object_counts(conn, database)
            now = list_tables(conn, database)
            if before != after or [t[0] for t in tables] != [t[0] for t in now]:
                raise ToolError(
                    "tables or other objects were created, changed or dropped during the dump, "
                    "which mysqldump cannot handle; run it again, or set backup.block_ddl"
                )
            info = self._compare(conn, database, tables, scanner, counted, cfg)
            if self._mark and (scanner.position or self.mariadb):
                info["binlog"] = self._dump_mark(scanner, cfg, conn) | {"at": seen}
            charset, collation = query(
                conn,
                "select default_character_set_name, default_collation_name"
                " from information_schema.schemata where schema_name = %s",
                database,
            )[0]
        objects = {k: n for k, n in before.items() if not self._is_skipped(k, args)}
        if not any(a.startswith("--ignore-table") for a in args):
            info["objects"] = objects
        info["settings"] = {"charset": charset, "collation": collation}
        if odd := [name for name, engine, _ in tables if engine not in _TRANSACTIONAL]:
            info["not_transactional"] = odd
            log.warning(
                "  %s: %d table(s) are not InnoDB, so they may have changed during the dump: %s",
                database,
                len(odd),
                ", ".join(odd[:5]),
            )
        return info

    @staticmethod
    def _is_skipped(kind: str, args: list[str]) -> bool:
        return any(_SKIPPED_BY.get(arg) == kind for arg in args)

    def _block_ddl(self, conn: Any) -> None:
        """Make CREATE, ALTER and DROP wait for as long as this connection is open."""
        if older(conn, 8):
            raise ToolError(NO_BLOCK_DDL)
        try:
            if self.mariadb:
                query(conn, "backup stage start")
                query(conn, "backup stage block_ddl")
            else:
                query(conn, "lock instance for backup")
        except mysql_errors() as exc:
            right = "RELOAD" if self.mariadb else "BACKUP_ADMIN"
            raise ToolError(f"block_ddl needs the right {right}: {explain(exc)}") from exc

    def _count_source(
        self, conn: Any, tables: list[tuple[str, str, int]], cfg: Config
    ) -> dict[str, int]:
        limit = cfg.backup.count_rows_max
        counted = {}
        for name, _, estimate in tables:
            if limit and estimate <= limit:
                counted[name] = _count(conn, name)
            else:  # find out now, and not in the middle of the dump, that someone has locked it
                query(conn, f"select 1 from {quote(name)} limit 0")  # noqa: S608
        return counted

    def _dump_mark(self, scanner: DumpScanner, cfg: Config, conn: Any) -> dict[str, Any]:
        if not scanner.position:
            raise ToolError("the dump does not say its position in the binary log")
        position = Position.of(*scanner.position)
        if position.file == self._mark.position.file:
            began = self._mark.created
        else:
            began = created(cfg.source, look_at(conn, cfg.source), position.file)
        return Mark(self._mark.server, began, position).dump()

    def _write_dump_in_peace(
        self, server: Endpoint, database: str, out: Path, cfg: Config, conn: Any
    ) -> tuple[DumpScanner, str | None]:
        """Write the dump, with its position if the server allows that quickly.

        MySQL does not tell the position of a snapshot. So all writes stop for the moment in which
        mysqldump opens its snapshot, and the position is read then. mysqldump can do that itself,
        but on a busy server it may block everybody for as long as the slowest statement takes.
        A backup without its position is still better than none.
        """
        if self.mariadb or not self._mark:
            return self._write_dump(server, database, out, cfg, conn)
        for _ in range(3):
            try:
                with server.connect() as locker:
                    read_lock(locker)
                    held = Held(locker)
                    try:
                        return self._write_dump(server, database, out, cfg, conn, held)
                    finally:
                        held.release()
            except _HeldTooLong:
                out.unlink(missing_ok=True)
            except mysql_errors() as exc:
                out.unlink(missing_ok=True)
                if exc.args[0] != 1205:
                    raise ToolError(f"cannot read the position: {explain(exc)}") from exc
                break
        log.warning(
            "  %s: the server was too busy for a read lock, so this dump does not know its "
            "position in the binary log",
            database,
        )
        return self._write_dump(server, database, out, cfg, conn)

    def _write_dump(
        self,
        server: Endpoint,
        database: str,
        out: Path,
        cfg: Config,
        conn: Any,
        held: Held | None = None,
    ) -> tuple[DumpScanner, str | None]:
        """Returns what is in the dump, and a moment right after its position was read."""
        scanner, seen = DumpScanner(), None
        timeout = _seconds(cfg.backup.timeout)
        command = self._dump_command(database, cfg)
        position = held.position if held else None
        with program(server, command, timeout) as (proc, errors):
            with _new_dump(out, int(cfg.backup.compress)) as fh:
                if position:
                    line = position_line(position)
                    fh.write(line)
                    scanner.feed(line)
                for line in proc.stdout:
                    fh.write(line)
                    scanner.feed(line)
                    if held and scanner.reading:
                        held.release()
                        if held.too_long:
                            raise _HeldTooLong("mysqldump took too long to connect")
                        held = None
                    if scanner.position and scanner.reading and seen is None:
                        seen = iso(utc_now(conn) + timedelta(seconds=1))
            proc.wait()
            if proc.returncode == 0 and (said := error_text(errors)):
                log.warning("%s: %s", self.title, said[-2000:])
        if not scanner.complete:
            raise ToolError("the dump has no end mark, so it is not complete")
        return scanner, seen

    def _compare(
        self,
        conn: Any,
        database: str,
        tables: list[tuple[str, str, int]],
        scanner: DumpScanner,
        counted: dict[str, int],
        cfg: Config,
    ) -> dict[str, Any]:
        """What is in the dump, after making sure that this is what the server has."""
        rows, info = dict(scanner.rows), {}
        ignored = {
            arg.partition("=")[2].removeprefix(f"{database}."): arg.startswith("--ignore-table=")
            for arg in cfg.backup.mysqldump_args
            if arg.startswith(("--ignore-table=", "--ignore-table-data="))
        }
        absent = [name for name, _, _ in tables if name not in rows]
        if lost := [name for name in absent if name not in ignored]:
            listed = ", ".join(lost[:5]) + (" ..." if len(lost) > 5 else "")
            raise ToolError(f"the dump left out {len(lost)} table(s): {listed}")
        if left_out := [name for name, _, _ in tables if name in ignored]:
            log.info("  %d table(s) left out by mysqldump_args", len(left_out))
            info["excluded_tables"] = left_out
        for name in ignored:
            rows.pop(name, None)
        for name in rows.keys() - counted.keys():
            if rows[name] == 0 and query(conn, f"select 1 from {quote(name)} limit 1"):  # noqa: S608
                raise ToolError(f"the dump has no rows of {name}, but the server does")
        for name, expected in counted.items():
            if name not in rows or rows[name] == expected:
                continue
            # The dump starts a moment after the count, so a busy table may differ a little.
            again = _count(conn, name)
            low, high = sorted((expected, again))
            slack = max(100, high // 20)
            if not low - slack <= rows[name] <= high + slack:
                raise ToolError(f"the dump has {rows[name]} rows of {name}, the server {again}")
        return {**info, "tables": len(rows), "table_rows": rows, "exact_counts": list(rows)}

    # -- reading files

    def dump_problem(self, path: Path, entry: dict[str, Any]) -> str | None:
        last = b""
        try:
            with _open_dump(path) as fh:
                while block := fh.read(4 * 1024 * 1024):
                    last = (last + block)[-400:]
        except (OSError, EOFError, zlib.error) as exc:
            return f"cannot be unpacked: {exc}"
        return None if b"-- Dump completed" in last else "is not complete"

    def globals_problem(self, path: Path) -> str | None:
        with open_file(path) as fh:
            return None if fh.read().rstrip().endswith(ACCOUNTS_END) else "is not complete"

    # -- restoring

    def create_database(self, server: Endpoint, name: str, settings: dict[str, str]) -> str:
        base = f"create database {quote(name)}"
        attempts = [(base, "")]
        charset, collation = settings.get("charset", ""), settings.get("collation", "")
        if re.fullmatch(r"\w+", charset) and re.fullmatch(r"\w+", collation):
            same = f"{base} character set {charset} collate {collation}"
            attempts = [(same, ""), (base, f"collation {collation} not available here")]
        with server.connect() as conn:
            for number, (statement, note) in enumerate(attempts, 1):
                try:
                    query(conn, statement)
                    return note
                except mysql_errors() as exc:
                    if exc.args[0] == 1007:
                        raise DatabaseExists(name) from exc
                    if exc.args[0] not in (1115, 1273) or number == len(attempts):
                        raise ToolError(f"cannot create {name}: {explain(exc)}") from exc
        return ""

    def drop_database(self, server: Endpoint, name: str) -> None:
        with server.connect() as conn:
            query(conn, f"drop database if exists {quote(name)}")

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
        rewriter = Rewriter(
            entry["database"],
            name,
            drop_definers=not keep_owners,
            # The events of a copy must not start to work next to those of the original.
            disable_events=scratch or name != entry["database"],
        )
        rewriter.forget_mode = self._forgets_mode(server)
        with _open_dump(path) as fh:
            said = self._feed(server, name, rewriter.lines(fh), timeout, skip_binlog=scratch)
        without = self._judge(said, name, rewriter.views_at, scratch)
        if without:
            listed = ", ".join(without[:5]) + (" ..." if len(without) > 5 else "")
            return Loaded(
                note=f"{len(without)} view(s) not tested, they read from other databases: {listed}",
                left_out={"views": len(without)},
            )
        if rewriter.disabled and not scratch:
            return Loaded(
                note=f"switched off in this copy: {rewriter.disabled} event(s). "
                "ALTER EVENT ... ENABLE starts them"
            )
        return Loaded()

    def _forgets_mode(self, server: Endpoint) -> bool:
        """MySQL 8.0 refuses a mode that was usual before."""
        with server.connect() as conn:
            return not self.mariadb and not older(conn, 8)

    def load_original(
        self, server: Endpoint, name: str, path: Path, timeout: float | None = None
    ) -> list[str]:
        """Load a dump as it is. Returns the views that wait for other databases."""
        rewriter = Rewriter(name, name, forget_mode=self._forgets_mode(server))
        with _open_dump(path) as fh:
            said = self._feed(server, name, rewriter.lines(fh), timeout, skip_binlog=True)
        return self._judge(said, name, rewriter.views_at, lenient=True)

    def load_views(self, server: Endpoint, name: str, path: Path, views: list[str]) -> list[str]:
        """Create these views again, from the end of the dump. Returns those that still fail."""
        rewriter = Rewriter(name, name)
        with _open_dump(path) as fh:
            said = self._feed(server, name, rewriter.lines(only_views(fh, views)), None, True)
        return self._judge(said, name, rewriter.views_at, lenient=True)

    def _feed(
        self,
        server: Endpoint,
        name: str,
        lines: Iterable[bytes],
        timeout: float | None,
        skip_binlog: bool,
    ) -> str:
        """Run a dump in a database. Returns the errors that the client printed."""
        client = find_program("client", self.mariadb)
        version = program_version(client, self.mariadb)
        with server.connect() as conn:
            if problem := lost_name(conn, version, [name]):
                raise ToolError(problem)
        args = [
            client,
            "--default-character-set=utf8mb4",
            "--max-allowed-packet=1G",
            "--binary-mode",  # no client commands, such as \! for the shell, from the file
            "--force",  # go on after an error, so that all of them are seen
        ]
        if skip_binlog and self._can_skip_binlog(server):
            args.append("--init-command=set session sql_log_bin = 0")
        args += ["--", name]
        with program(server, args, timeout, feed=True) as (proc, errors):
            proc.stdin.writelines(lines)
            proc.stdin.close()
            proc.wait()
            return error_text(errors)

    def _can_skip_binlog(self, server: Endpoint) -> bool:
        """Test copies don't belong in the binary log of the scratch server."""
        try:
            with server.connect() as conn:
                query(conn, "set session sql_log_bin = 0")
            return True
        except mysql_errors():
            return False

    def _judge(self, said: str, name: str, views_at: dict[int, str], lenient: bool) -> list[str]:
        """Sort the client's error messages. Returns the views that need another database.

        A view may read from another database, which a scratch server does not have. That is no
        fault of the backup, so a restore test only mentions it. Everything else is an error.
        """
        errors, without = [], []
        for line in re.findall(r"^ERROR\b.*$", said, re.M):
            match = re.match(r"ERROR (\d+) \(\w+\) at line (\d+):? (.*)", line)
            if not match:  # for example a lost connection
                errors.append(line)
                continue
            number, line_number, message = match.groups()
            view = views_at.get(int(line_number))
            if lenient and view and _needs_other_database(int(number), message, name, without):
                without.append(view)
            elif number == "1418":
                errors.append(f"line {line_number}: {_FUNCTION_REFUSED}")
            else:
                errors.append(f"line {line_number}: {message}")
        if errors:
            more = f" (and {len(errors) - 5} more errors)" if len(errors) > 5 else ""
            raise ToolError("; ".join(errors[:5]) + more, said)
        return without

    # -- looking into a restored database

    def tables(self, server: Endpoint, name: str) -> set[str]:
        with server.connect(name) as conn:
            return {table for table, _, _ in list_tables(conn, name)}

    @contextmanager
    def row_counter(self, server: Endpoint, name: str) -> Iterator[Callable[[str], int]]:
        with server.connect(name) as conn:
            yield lambda table: _count(conn, table)

    def objects(self, server: Endpoint, name: str) -> dict[str, int]:
        with server.connect(name) as conn:
            return object_counts(conn, name)

    def fetch_one(self, server: Endpoint, name: str, sql: str) -> Row | None:
        with server.connect(name) as conn:
            rows = query(conn, sql)
        return rows[0] if rows else None

    def analyze(self, server: Endpoint, name: str) -> None:
        with server.connect(name) as conn:
            for table, _, _ in list_tables(conn, name):
                query(conn, f"analyze table {quote(table)}")

    # -- doctor

    def tool_findings(self, cfg: Config) -> list[Finding]:
        found: list[Finding] = []
        for kind in ("dump", "client") if cfg.logical else ():
            try:
                path = find_program(kind, self.mariadb)
                version = ".".join(map(str, program_version(path, self.mariadb)))
                found.append((True, f"{Path(path).name} {version} found"))
            except ToolError as exc:
                found.append((False, str(exc)))
        return found

    def source_findings(self, cfg: Config) -> list[Finding]:
        source = self.source(cfg.source)
        try:
            version, text = self.version(source)
        except Exception as exc:
            return [(False, f"cannot connect to source: {mask(str(exc)).strip()}")]
        found: list[Finding] = [(True, f"source {source.describe()} is {self.title} {text}")]
        if cfg.logical and shutil.which("mariadb-dump" if self.mariadb else "mysqldump"):
            try:
                self.check_client(version)
            except ToolError as exc:
                found.append((False, str(exc)))
        names = cfg.source.databases
        if names == "all":
            names = self.databases(source, cfg.source.exclude)
        with source.connect() as conn:
            grants = _grants(conn)
            if cfg.logical:
                found += self._dump_findings(cfg, conn, grants, names)
            if cfg.binlog:
                found += self._binlog_findings(cfg, conn, grants, names)
            if cfg.physical:
                from .mysql_physical import findings

                found += findings(cfg, conn)
        return found

    def _dump_findings(
        self, cfg: Config, conn: Any, grants: list[str], names: list[str]
    ) -> list[Finding]:
        args = cfg.backup.mysqldump_args
        found: list[Finding] = []
        lacking = {db: missing_rights(grants, db, args) for db in names}
        for db, missing in lacking.items():
            if missing:
                found.append((False, f"{cfg.source.user} needs for {db}: {', '.join(missing)}"))
        if not any(lacking.values()):
            found.append((True, f"the backup user may read all of {len(names)} database(s)"))
        if cfg.backup.block_ddl and older(conn, 8):
            found.append((False, NO_BLOCK_DDL))
        limited = not self.mariadb and not older(conn, 5, 7, 8)
        if limited and query(conn, "select @@global.max_execution_time")[0][0]:
            if program_version(find_program("dump", False), False) < (8, 4):
                text = "max_execution_time of the server also stops mysqldump before 8.4"
                found.append((False, f"{text}; use a newer one, or long dumps will fail"))
        for db in names:
            if shutil.which("mariadb-dump" if self.mariadb else "mysqldump"):
                client = program_version(find_program("dump", self.mariadb), self.mariadb)
                if problem := lost_name(conn, client, names_in(conn, db)):
                    found.append((False, problem))
            if floats := query(conn, _FLOATS, db):
                what = f"{len(floats)} FLOAT column(s) of {db}, first {'.'.join(floats[0])}"
                found.append((True, f"{what}: {self.title}'s dump keeps 6 digits of them"))
            odd = [n for n, engine, _ in list_tables(conn, db) if engine not in _TRANSACTIONAL]
            if odd:
                what = f"{len(odd)} table(s) of {db} are not InnoDB, for example {odd[0]}"
                found.append((False, f"{what}: they may change while they are saved"))
        return found

    def _binlog_findings(
        self, cfg: Config, conn: Any, grants: list[str], names: list[str]
    ) -> list[Finding]:
        rights = self._binlog_rights(grants)
        if rights:
            what = f"{cfg.source.user} needs for binlog: {', '.join(rights)} ON *.*"
            return [(False, what)]
        seen = look_at(conn, cfg.source)
        if problem := seen.problem():
            return [(False, problem)]
        found: list[Finding] = [
            (True, f"the binary log can be received, {len(seen.sizes)} file(s)")
        ]
        if seen.keep_seconds and seen.keep_seconds < 86400:
            text = f"the server deletes its binary log after {human_duration(seen.keep_seconds)}"
            found.append((False, f"{text}; when this is down for longer, recovery has a hole"))
        slow = [f"{db}.{table}" for db in names for (table,) in query(conn, _WITHOUT_KEY, db)]
        if slow:
            text = f"{len(slow)} table(s) without a primary key, for example {slow[0]}"
            found.append((True, f"{text}: replaying changes of many rows in them takes long"))
        if not cfg.recovery_test_every:
            found.append((True, "recovery to an exact moment is not tested (consider doing it)"))
        return found

    def _binlog_rights(self, grants: list[str]) -> list[str]:
        held = rights_everywhere(grants)
        if "ALL PRIVILEGES" in held:
            return []
        options = (
            [{"REPLICATION SLAVE"}, {"BINLOG MONITOR", "REPLICATION CLIENT"}]
            if self.mariadb
            else [{"REPLICATION SLAVE"}, {"REPLICATION CLIENT"}, {"RELOAD"}]
        )
        return [min(choice) for choice in options if not choice & held]

    def scratch_findings(self, source: Endpoint, scratch: Endpoint) -> list[Finding]:
        def settings(server: Endpoint) -> dict[str, int]:
            names = ("lower_case_table_names", "max_allowed_packet", "log_bin")
            with server.connect() as conn:
                found = {n: int(query(conn, f"select @@{n}")[0][0]) for n in names}
                trusts = query(conn, "select @@log_bin_trust_function_creators")[0][0]
            found["any_function"] = int(bool(trusts) or not found["log_bin"])
            return found

        here, there = settings(source), settings(scratch)
        found: list[Finding] = []
        if here["lower_case_table_names"] != there["lower_case_table_names"]:
            text = "lower_case_table_names is not the same on the source and the scratch server"
            found.append((False, f"{text}; tables may come back under other names"))
        if there["max_allowed_packet"] < here["max_allowed_packet"]:
            text = "max_allowed_packet of the scratch server is smaller than on the source"
            found.append((False, f"{text}; long rows may not fit"))
        if here["any_function"] and not there["any_function"]:
            text = "the scratch server may refuse stored functions"
            found.append(
                (False, f"{text}; start it with --skip-log-bin or log_bin_trust_function_creators")
            )
        return found


def mysql_errors() -> type[Exception]:
    return mysqltools._driver().MySQLError


def explain(exc: Exception) -> str:
    return mask(str(exc.args[1] if len(exc.args) > 1 else exc)).strip()


def _needs_other_database(number: int, message: str, name: str, without: list[str]) -> bool:
    if number == 1049:  # unknown database
        return True
    if number not in (1146, 1305, 1356):  # no such table, no such function, broken view
        return False
    match = re.search(
        r"'(?P<db>.+?)\.(?P<item>.+?)'|(?P<db2>\S+)\.(?P<item2>\S+) does not", message
    )
    if not match:
        return False
    database, item = match["db"] or match["db2"], match["item"] or match["item2"]
    return database.lower() != name.lower() or item in without
