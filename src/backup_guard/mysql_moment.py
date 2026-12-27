"""A record of what MySQL or MariaDB held at one exact position in its binary log.

A consistent snapshot and its position belong together. MariaDB tells the position of a snapshot.
MySQL does not, so all writes have to wait for the moment that it takes to open a snapshot and
read the position; mysqldump does the same for every backup that has to know where it is.
"""

from __future__ import annotations

import logging
from typing import Any

from .binlog import Position
from .binlog_stream import server_position
from .config import Config
from .manifest import iso, save_state
from .mysql import (
    _TRANSACTIONAL,
    _lock_timeout,
    explain,
    list_tables,
    mysql_errors,
    read_lock,
)
from .mysqltools import SYSTEM_DATABASES, Endpoint, query, quote, utc_now

log = logging.getLogger(__name__)

STATE = "binlog-moment"
# Short values are compared as they are, all others by their hash.
_SHORT = {"tinyint", "smallint", "mediumint", "int", "bigint", "year", "date"}

Fingerprint = list  # [rows, sum of the hashes of all rows, as text]


def fingerprint(conn: Any, database: str, table: str) -> Fingerprint:
    columns = query(
        conn,
        "select column_name, data_type from information_schema.columns"
        " where table_schema = %s and table_name = %s order by ordinal_position",
        database,
        table,
    )
    parts = [
        f"ifnull({quote(name) if kind.lower() in _SHORT else f'sha2({quote(name)}, 256)'}, '-')"
        for name, kind in columns
    ]
    row = f"sha2(concat_ws(',', {', '.join(parts)}), 256)"
    rows, total = query(
        conn,
        f"select count(*), coalesce(sum(cast(conv(left({row}, 15), 16, 10) as unsigned)), 0)"  # noqa: S608
        f" from {quote(database)}.{quote(table)}",
    )[0]
    return [int(rows), str(total)]


def prepare(conn: Any) -> None:
    """Values are compared as text, so both sides have to write them in the same way."""
    query(conn, "set session time_zone = '+00:00', sql_mode = ''")


def _open_snapshot(conn: Any, cfg: Config, mariadb: bool) -> Position:
    if mariadb:
        query(conn, "start transaction with consistent snapshot")
        status = dict(query(conn, "show status like 'binlog_snapshot_%%'"))
        lowered = {name.lower(): value for name, value in status.items()}
        if file := lowered.get("binlog_snapshot_file"):
            return Position.of(file, int(lowered["binlog_snapshot_position"]))
        query(conn, "rollback")
    read_lock(conn)
    query(conn, _lock_timeout(cfg))
    try:
        query(conn, "start transaction with consistent snapshot")
        return server_position(conn)
    finally:
        query(conn, "unlock tables")


def record_moment(cfg: Config, source: Endpoint, databases: list[str]) -> dict[str, Any]:
    """Write down a position and the data at it."""
    limit = cfg.backup.count_rows_max
    with source.connect() as conn:
        prepare(conn)
        query(conn, "set session transaction isolation level repeatable read")
        position = _open_snapshot(conn, cfg, source.mariadb)
        now = utc_now(conn)
        moment: dict[str, Any] = {
            "at": iso(now),
            "file": position.file,
            "position": position.offset,
            "databases": {},
        }
        for database in databases:
            moment["databases"][database] = _read(conn, database, limit)
        query(conn, "rollback")
    save_state(cfg.backup.storage, cfg.source.key, STATE, moment)
    return moment


def _read(conn: Any, database: str, limit: int) -> dict[str, Any]:
    tables: dict[str, Fingerprint] = {}
    left_out = 0
    for name, engine, estimate in list_tables(conn, database):
        # Only these are in a snapshot. Others go on changing.
        if engine not in _TRANSACTIONAL or estimate > limit:
            left_out += 1
            continue
        try:
            tables[name] = fingerprint(conn, database, name)
        except mysql_errors() as exc:  # dropped or altered after the snapshot
            log.debug("%s.%s: %s", database, name, explain(exc))
            left_out += 1
    return {"tables": tables, "left_out": left_out}


def compare(conn: Any, database: str, recorded: dict[str, Any]) -> list[str]:
    """What is different in the copy of one database. Empty when everything is the same."""
    prepare(conn)
    there = {name for name, _, _ in list_tables(conn, database)}
    off = []
    for table, expected in recorded["tables"].items():
        if table not in there:
            off.append(f"{table}: missing")
            continue
        found = fingerprint(conn, database, table)
        if found[0] != expected[0]:
            off.append(f"{table}: {found[0]} rows instead of {expected[0]}")
        elif found != expected:
            off.append(f"{table}: {found[0]} rows, but other contents")
    return off


def user_databases(conn: Any) -> list[str]:
    names = [name for (name,) in query(conn, "show databases")]
    return [name for name in names if name.lower() not in SYSTEM_DATABASES]
