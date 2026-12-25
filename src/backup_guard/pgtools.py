"""Thin wrappers around the PostgreSQL client tools and psycopg.

Passwords are passed through the environment (PGPASSWORD), never on the
command line, so they don't show up in `ps` output or logs.
"""

from __future__ import annotations

import logging
import re
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from .config import SourceConfig
from .secrets import child_env, mask, register
from .tools import ToolError, find_tool, password_from

log = logging.getLogger(__name__)


@dataclass
class Endpoint:
    """Where a tool or connection should point, plus the env it needs."""

    conninfo: str
    password: str | None = None

    def for_db(self, dbname: str) -> Endpoint:
        return Endpoint(make_conninfo(self.conninfo, dbname=dbname), self.password)

    def env(self) -> dict[str, str]:
        env = child_env()
        if self.password is not None:
            env["PGPASSWORD"] = self.password
        return env

    def connect(self, dbname: str | None = None, autocommit: bool = True) -> psycopg.Connection:
        info = make_conninfo(self.conninfo, dbname=dbname) if dbname else self.conninfo
        kwargs = {"password": self.password} if self.password is not None else {}
        return psycopg.connect(info, autocommit=autocommit, connect_timeout=15, **kwargs)

    def describe(self) -> str:
        parts = conninfo_to_dict(self.conninfo)
        host = parts.get("host", "localhost")
        port = parts.get("port", "5432")
        db = parts.get("dbname", "")
        return f"{parts.get('user', '')}@{host}:{port}/{db}".lstrip("@")


def source_endpoint(source: SourceConfig) -> Endpoint:
    params = {
        "host": source.host,
        "port": str(source.port),
        "user": source.user,
        "dbname": source.maintenance_db,
        "application_name": "backup-guard",
    }
    if source.sslmode:
        params["sslmode"] = source.sslmode
    if source.ssl_ca:
        params["sslrootcert"] = str(source.ssl_ca)
    return Endpoint(make_conninfo("", **params), password_from(source.password_env))


def target_endpoint(conninfo: str, password_env: str | None = None) -> Endpoint:
    """Endpoint from a libpq connection string.

    A password written inside the string is taken out of it, because the string ends up on
    the command line of pg_restore, where every user of the machine can read it.
    """
    try:
        params = conninfo_to_dict(conninfo)
    except psycopg.Error as exc:
        raise ToolError(f"not a valid connection string: {mask(str(exc)).strip()}") from None
    if params.pop("sslpassword", None):
        raise ToolError("sslpassword is not supported in a connection string: `ps` would show it")
    embedded = params.pop("password", None)
    password = password_from(password_env) if password_env else embedded
    register(password)
    params["application_name"] = "backup-guard"
    return Endpoint(make_conninfo("", **params), password)


def tool_major_version(name: str) -> int:
    out = subprocess.run(
        [find_tool(name), "--version"], env=child_env(), capture_output=True, text=True, check=True
    )
    match = re.search(r"(\d+)(?:\.\d+)?", out.stdout)
    if not match:
        raise ToolError(f"cannot read version of {name}: {out.stdout!r}")
    return int(match.group(1))


def server_info(endpoint: Endpoint) -> tuple[int, str]:
    """Return (major version, full version string) of the server."""
    with endpoint.connect() as conn:
        num = conn.execute("show server_version_num").fetchone()[0]
        full = conn.execute("show server_version").fetchone()[0]
    return int(num) // 10000, full


def identify_system(endpoint: Endpoint) -> tuple[str, int]:
    """System identifier and timeline of the cluster. Needs only the REPLICATION attribute."""
    replication = Endpoint(make_conninfo(endpoint.conninfo, replication="true"), endpoint.password)
    with replication.connect() as conn:
        row = conn.execute("IDENTIFY_SYSTEM").fetchone()
    system_id = row[0].decode() if isinstance(row[0], bytes) else str(row[0])
    return system_id, int(row[1])


def list_databases(endpoint: Endpoint, exclude: Sequence[str]) -> list[str]:
    with endpoint.connect() as conn:
        rows = conn.execute(
            "select datname from pg_database"
            " where datallowconn and not datistemplate order by datname"
        ).fetchall()
    return [r[0] for r in rows if r[0] not in exclude]


_USER_SCHEMAS = """n.nspname not in ('pg_catalog', 'information_schema')
      and n.nspname not like 'pg\\_toast%' and n.nspname not like 'pg\\_temp%'"""

# Tables that belong to an extension are left out: pg_dump saves the extension, not its tables.
TABLES_SQL = f"""
    select quote_ident(n.nspname) || '.' || quote_ident(c.relname), n.nspname, c.relname,
           (case when c.reltuples > 0 then c.reltuples
                 else coalesce(s.n_live_tup, 0) end)::bigint
    from pg_class c
    join pg_namespace n on n.oid = c.relnamespace
    left join pg_stat_user_tables s on s.relid = c.oid
    where c.relkind = 'r' and {_USER_SCHEMAS}
      and not exists (select 1 from pg_depend d where d.classid = 'pg_class'::regclass
                      and d.objid = c.oid and d.deptype = 'e')
    order by 1
"""


def _not_in_extension(catalog: str, alias: str) -> str:
    return (
        f"not exists (select 1 from pg_depend d where d.classid = '{catalog}'::regclass"
        f" and d.objid = {alias}.oid and d.deptype = 'e')"
    )


# What pg_dump recreates besides table rows. Invalid indexes are skipped, as pg_dump does.
OBJECTS_SQL = f"""
    select 'views', count(*) from pg_class c join pg_namespace n on n.oid = c.relnamespace
      where c.relkind in ('v', 'm') and {_USER_SCHEMAS} and {_not_in_extension("pg_class", "c")}
    union all
    select 'sequences', count(*) from pg_class c join pg_namespace n on n.oid = c.relnamespace
      where c.relkind = 'S' and {_USER_SCHEMAS} and {_not_in_extension("pg_class", "c")}
    union all
    select 'indexes', count(*) from pg_index i join pg_class c on c.oid = i.indrelid
      join pg_namespace n on n.oid = c.relnamespace
      where i.indisvalid and {_USER_SCHEMAS} and {_not_in_extension("pg_class", "c")}
    union all
    select 'constraints', count(*) from pg_constraint k
      join pg_class c on c.oid = k.conrelid join pg_namespace n on n.oid = c.relnamespace
      where k.contype in ('c', 'f', 'p', 'u', 'x') and k.conparentid = 0
      and {_USER_SCHEMAS} and {_not_in_extension("pg_class", "c")}
    union all
    select 'functions', count(*) from pg_proc p join pg_namespace n on n.oid = p.pronamespace
      where {_USER_SCHEMAS} and {_not_in_extension("pg_proc", "p")}
    union all
    select 'triggers', count(*) from pg_trigger t join pg_class c on c.oid = t.tgrelid
      join pg_namespace n on n.oid = c.relnamespace
      where not t.tgisinternal and t.tgparentid = 0 and {_USER_SCHEMAS}
      and {_not_in_extension("pg_class", "c")}
    union all
    select 'extensions', count(*) from pg_extension
    union all
    select 'large objects', count(*) from pg_largeobject_metadata
"""

# A long backup must not be cut short by limits that are meant for applications.
_NO_LIMITS_SQL = """
    select set_config(name, '0', false) from pg_settings
    where name in ('statement_timeout', 'idle_in_transaction_session_timeout',
                   'idle_session_timeout', 'transaction_timeout')
"""


@dataclass(frozen=True)
class Table:
    """`name` is quoted by the server, so it is safe to use as an identifier in SQL."""

    name: str
    schema: str
    table: str
    estimate: int


def lift_limits(conn: psycopg.Connection) -> None:
    conn.execute("set statement_timeout = 0")  # on its own first: it applies to the next one too
    conn.execute(_NO_LIMITS_SQL)
    # Fail instead of silently counting only the rows that a row security policy lets us see.
    conn.execute("set row_security = off")


def list_tables(conn: psycopg.Connection) -> list[Table]:
    return [Table(*row) for row in conn.execute(TABLES_SQL).fetchall()]


def object_counts(conn: psycopg.Connection) -> dict[str, int]:
    return {kind: int(count) for kind, count in conn.execute(OBJECTS_SQL).fetchall()}


def count_rows(conn: psycopg.Connection, table: str) -> int:
    """Exact row count. `table` must be the name of a Table returned by list_tables()."""
    return int(conn.execute(f"select count(*) from {table}").fetchone()[0])  # noqa: S608


def database_settings(conn: psycopg.Connection) -> dict[str, str]:
    """Encoding and locale of the connected database, needed to create it again."""
    row = conn.execute(
        "select pg_encoding_to_char(encoding) as encoding, to_jsonb(d) as d"
        " from pg_database d where datname = current_database()"
    ).fetchone()
    raw = row[1]
    settings = {
        "encoding": row[0],
        "collate": raw.get("datcollate"),
        "ctype": raw.get("datctype"),
        "provider": {"i": "icu", "b": "builtin"}.get(raw.get("datlocprovider"), "libc"),
        "locale": raw.get("datlocale") or raw.get("daticulocale"),
    }
    return {k: v for k, v in settings.items() if v}


def server_identity(endpoint: Endpoint) -> tuple[str, str]:
    """Tells two servers apart, whatever names and addresses are used to reach them."""
    with endpoint.connect() as conn:
        row = conn.execute(
            "select extract(epoch from pg_postmaster_start_time())::text, current_setting('port')"
        ).fetchone()
    return row[0], row[1]


def archive_table_names(toc: str) -> set[str]:
    """Every 'schema table' whose data is listed by `pg_restore --list`.

    A line ends in 'schema table owner' and each part may hold spaces, so all the ways to
    read the line are kept; callers look for exact names.
    """
    found: set[str] = set()
    for line in toc.splitlines():
        _, marker, rest = line.partition(" TABLE DATA ")
        if marker and not line.startswith(";"):
            words = rest.split(" ")
            found.update(" ".join(words[:end]) for end in range(2, len(words)))
    return found
