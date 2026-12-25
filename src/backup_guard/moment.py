"""A record of what the data looked like at one exact position in the WAL.

A restore test recovers a copy to that position and compares every table: the same number of rows
and the same contents. That proves that the physical backup, the whole WAL archive after it and
the recovery work together, and not only that a server starts.

The position has to fit the data exactly, and a server never stands still. So this looks for an
instant in which no transaction ended: a snapshot, then the position in the WAL, then a second
snapshot that is equal to the first. All tables are then read in the first one.

One thing is left. A transaction writes its commit to the WAL a little before others can see it. So
commits right before the position may belong to transactions that the snapshot does not have yet,
and on a busy server they often do. The WAL tells: see `stop_before`.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from typing import Any

import psycopg

from .config import Config
from .manifest import iso, load_state, save_state
from .pgtools import Endpoint, lift_limits, list_databases, list_tables, source_endpoint
from .secrets import mask
from .wal import format_lsn, parse_lsn

log = logging.getLogger(__name__)

STATE = "wal-moment"
MAX_DATABASES = 10
QUIET_WITHIN = 15.0
ATTEMPTS = 8

# Values are compared as text, so both sides have to write them in the same way.
_SAME_TEXT = (
    "set datestyle = 'ISO, YMD'",
    "set intervalstyle = 'postgres'",
    "set timezone = 'UTC'",
    "set extra_float_digits = 1",
    "set bytea_output = 'hex'",
    "set search_path = 'pg_catalog'",
)
# Tables whose contents are not in the WAL, or that this user may not read.
_NOT_COMPARABLE = """
    select quote_ident(n.nspname) || '.' || quote_ident(c.relname)
    from pg_class c join pg_namespace n on n.oid = c.relnamespace
    where c.relkind = 'r' and (c.relpersistence <> 'p'
      or not has_schema_privilege(n.oid, 'usage') or not has_table_privilege(c.oid, 'select'))
"""

Fingerprint = list  # [rows, sum of the hashes of all rows, as text]


@dataclass(frozen=True)
class Snapshot:
    """Which transactions are complete for a reader: pg_current_snapshot()."""

    xmax: int  # this one and all later ones are not
    running: frozenset[int]

    @classmethod
    def parse(cls, text: str) -> Snapshot:
        _, xmax, running = text.split(":")
        return cls(int(xmax), frozenset(int(xid) for xid in running.split(",") if xid))

    def sees(self, xid: int) -> bool:
        """`xid` as the WAL has it, with 32 bits. Numbers go round and round."""
        if (xid - self.xmax) % 2**32 < 2**31:
            return False
        return xid not in {number % 2**32 for number in self.running}


def stop_before(commits: list[tuple[int, int]], lsn: int, snapshot: Snapshot) -> int | None:
    """The position at which the WAL holds exactly what the snapshot sees.

    `commits` are the last ones before `lsn`: [(position, transaction)] in order. None when
    transactions became visible in another order than they were written; then no position fits.
    """
    seen = [snapshot.sees(xid) for _, xid in commits]
    while seen and not seen[-1]:
        seen.pop()
        lsn = commits[len(seen)][0]
    return lsn if all(seen) else None


FindStop = Callable[[Snapshot, int], "int | None"]


def prepare(conn: psycopg.Connection) -> None:
    lift_limits(conn)
    for statement in _SAME_TEXT:
        conn.execute(statement)


def fingerprint(conn: psycopg.Connection, table: str) -> Fingerprint:
    """`table` must be the name of a Table returned by list_tables()."""
    rows, total = conn.execute(
        "select count(*), coalesce(sum(hashtextextended("  # noqa: S608
        f'backup_guard_row::text collate "C", 0)), 0)::text from {table} backup_guard_row'
    ).fetchone()
    return [int(rows), total]


@contextmanager
def _read_only(conn: psycopg.Connection) -> Iterator[None]:
    conn.execute("begin isolation level repeatable read, read only")
    try:
        yield
    finally:
        if not conn.broken:
            conn.execute("rollback")


def _biggest_databases(source: Endpoint, names: list[str]) -> list[str]:
    if len(names) <= MAX_DATABASES:
        return names
    with source.connect() as conn:
        rows = conn.execute(
            "select datname from pg_database where datname = any(%s)"
            " order by has_database_privilege(oid, 'connect') desc,"
            " case when has_database_privilege(oid, 'connect') then pg_database_size(oid) end desc",
            (names,),
        ).fetchall()
    return [r[0] for r in rows[:MAX_DATABASES]]


def record_moment(
    cfg: Config, find_stop: FindStop, quiet_within: float = QUIET_WITHIN
) -> dict[str, Any]:
    """Write down a position and the data at it. Raises psycopg.Error when not even that works.

    `find_stop` waits for the WAL to arrive, and looks for the position that fits a snapshot.
    """
    source = source_endpoint(cfg.source)
    names = _biggest_databases(source, list_databases(source, []))
    limit = cfg.backup.count_rows_max
    deadline = time.monotonic() + quiet_within
    attempts = 0
    with source.connect() as watcher, ExitStack() as stack:
        if watcher.execute("select pg_is_in_recovery()").fetchone()[0]:
            return _replayed(cfg, watcher)
        connections: dict[str, psycopg.Connection] = {}
        for name in names if limit else []:
            try:
                connections[name] = stack.enter_context(source.for_db(name).connect())
                prepare(connections[name])
            except psycopg.Error as exc:
                log.warning("  %s cannot be compared: %s", name, mask(str(exc)).strip())
                connections.pop(name, None)
        while True:
            with ExitStack() as transactions:
                seen = set()
                for conn in connections.values():
                    transactions.enter_context(_read_only(conn))
                    seen.add(conn.execute("select pg_current_snapshot()::text").fetchone()[0])
                at, lsn = watcher.execute(
                    "select clock_timestamp(), pg_current_wal_insert_lsn()::text"
                ).fetchone()
                seen.add(watcher.execute("select pg_current_snapshot()::text").fetchone()[0])
                stop = None
                if len(seen) == 1:
                    _write_something(watcher)
                    attempts += 1
                    snapshot = Snapshot.parse(seen.pop())
                    waited = time.monotonic()
                    stop = find_stop(snapshot, parse_lsn(lsn))
                    deadline += time.monotonic() - waited
                if stop is not None:
                    moment = {"at": iso(at), "lsn": format_lsn(stop), "exact": True}
                    moment["snapshot"] = [snapshot.xmax, *sorted(snapshot.running)]
                    moment["databases"] = {n: _read(c, limit) for n, c in connections.items()}
                    break
                if attempts >= ATTEMPTS or time.monotonic() > deadline:
                    _write_something(watcher)
                    moment = {"at": iso(at), "lsn": lsn, "exact": False, "databases": {}}
                    break
            time.sleep(0.05)
    save_state(cfg.backup.storage, cfg.source.key, STATE, moment)
    return moment


def _replayed(cfg: Config, watcher: psycopg.Connection) -> dict[str, Any]:
    """A standby shows what was replayed, but not at which position a snapshot was taken."""
    at, lsn = watcher.execute("select clock_timestamp(), pg_last_wal_replay_lsn()::text").fetchone()
    moment = {"at": iso(at), "lsn": lsn, "exact": False, "databases": {}}
    save_state(cfg.backup.storage, cfg.source.key, STATE, moment)
    return moment


def _write_something(watcher: psycopg.Connection) -> None:
    """Recovery stops when it sees something after the position, and an idle server is silent."""
    try:
        watcher.execute("select pg_logical_emit_message(true, 'backup-guard', 'recovery test')")
    except psycopg.Error as exc:  # then the next transaction of anybody will do
        log.debug("cannot write to the WAL: %s", exc)


def _read(conn: psycopg.Connection, limit: int) -> dict[str, Any]:
    hidden = {row[0] for row in conn.execute(_NOT_COMPARABLE)}
    tables: dict[str, Fingerprint] = {}
    left_out = 0
    for table in list_tables(conn):
        if table.name in hidden or table.estimate > limit:
            left_out += 1
            continue
        try:
            with conn.transaction():
                tables[table.name] = fingerprint(conn, table.name)
        except psycopg.Error as exc:  # for example a row security policy
            log.debug("%s: %s", table.name, mask(str(exc)))
            left_out += 1
    return {"tables": tables, "left_out": left_out}


def last_moment(cfg: Config) -> dict[str, Any] | None:
    return load_state(cfg.backup.storage, cfg.source.key, STATE)


def committed_after_all(conn: psycopg.Connection, moment: dict[str, Any]) -> bool:
    """True when a transaction that the record does not have is complete in the copy.

    `stop_before` looks at the last commits only. If one from long before was still invisible,
    then the record and the copy rightly differ, and that is no fault of the backup.
    """
    xmax, *running = moment["snapshot"]
    here = conn.execute("select pg_snapshot_xmax(pg_current_snapshot())::text").fetchone()[0]
    for xid in [*running, *range(xmax, min(int(here), xmax + 10_000))]:
        status = "select pg_xact_status(%s::text::xid8)"
        if xid < int(here) and conn.execute(status, (str(xid),)).fetchone()[0] == "committed":
            return True
    return False


def compare(conn: psycopg.Connection, recorded: dict[str, Any]) -> list[str]:
    """What is different in the copy of one database. Empty when everything is the same."""
    prepare(conn)
    there = {t.name for t in list_tables(conn)}
    off = []
    for table, expected in recorded["tables"].items():
        if table not in there:
            off.append(f"{table}: missing")
            continue
        found = fingerprint(conn, table)
        if found[0] != expected[0]:
            off.append(f"{table}: {found[0]} rows instead of {expected[0]}")
        elif found != expected:
            off.append(f"{table}: {found[0]} rows, but other contents")
    return off
