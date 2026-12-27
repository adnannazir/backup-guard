"""Replays a binary log into a server that was filled from a backup.

A backup holds one dump for each database, made one after the other. So each database has a
position of its own from which on the log applies to it, and before that the log has to leave it
alone. Databases that are not recovered are left alone all the time.

Rows go to the server in the form they have in the log, with the BINLOG statement, which is what
mysqlbinlog does. Statements run with the settings that their session had. What a transaction did
arrives whole or not at all, in the order in which the transactions were committed.
"""

from __future__ import annotations

import base64
import logging
import re
import struct
import time
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from typing import Any

from . import binlog_sql as sql
from .binlog import (
    ANONYMOUS_GTID,
    FORMAT,
    GTID,
    GTIDS,
    INCIDENT,
    MARIADB_GTID,
    PACKED_ROWS,
    QUERY,
    QUERY_PACKED,
    ROWS,
    TABLE_MAP,
    TRANSACTION_PAYLOAD,
    XA_PREPARE,
    XID,
    BinlogError,
    Event,
    Position,
    Series,
    checks_itself,
    written_by,
)
from .binlog_unpack import payload_events, plain_rows
from .mysqltools import SYSTEM_DATABASES, query, quote, server_version

log = logging.getLogger(__name__)

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
# Rows are sent in statements of about this size, and one transaction does not get bigger.
CHUNK = 8 * 1024 * 1024
_END_OF_STATEMENT = 1
_NO_TABLE = 0xFFFFFF  # MariaDB ends a statement with an event for no table
_STANDALONE, _PREPARED_XA = 1, 64  # flags of a transaction in MariaDB
# POSTGRESQL, ORACLE, MSSQL, DB2, MAXDB, NO_KEY_OPTIONS, NO_TABLE_OPTIONS, NO_FIELD_OPTIONS,
# MYSQL323, MYSQL40 and NO_AUTO_CREATE_USER
_GONE_MODES = 0x3FF00 | 1 << 28
_START_ALTER, _ROLLBACK_ALTER = 2, 8
# What the server says when a view reads something that is not there.
_VIEW_ERRORS = (1049, 1146, 1305, 1356)


@dataclass(frozen=True)
class Goal:
    """Where to stop. Without time and position, go on to the last whole transaction."""

    time: datetime | None = None
    position: Position | None = None

    def __str__(self) -> str:
        if self.time:
            return self.time.isoformat(sep=" ")
        return str(self.position) if self.position else "the end of the binary log"


class _TooLate(Exception):
    """The transaction that has just been read was committed after the goal."""


def committed_at(event: Event) -> datetime:
    """When a transaction was committed: from its first event.

    MySQL writes microseconds there. MariaDB has whole seconds only, rounded down.
    """
    if event.type in (GTID, ANONYMOUS_GTID) and len(event.body) >= 49 and event.body[25] == 2:
        micros = int.from_bytes(event.body[42:49], "little") & ~(1 << 55)
        return EPOCH + timedelta(microseconds=micros)
    return EPOCH + timedelta(seconds=event.timestamp)


# ----------------------------------------------------------------------------- which databases


class Selection:
    """Which databases take part, and from which position on."""

    def __init__(
        self,
        starts: dict[str, Position],
        never: Iterable[str] = (),
        others: bool = True,
        ignore_case: bool = False,
    ) -> None:
        self.ignore_case = ignore_case
        self.starts = {self._name(name): at for name, at in starts.items()}
        self.chosen = set(self.starts)
        self.never = {self._name(name) for name in (*never, *SYSTEM_DATABASES)}
        self.others = others  # also databases that are created later

    def _name(self, name: str) -> str:
        return name.lower() if self.ignore_case else name

    def has(self, name: str, at: Position) -> bool:
        start = self.starts.get(self._name(name))
        return start is not None and start <= at

    def created(self, name: str, at: Position) -> bool:
        """A database is created. Returns whether it takes part."""
        key = self._name(name)
        if key in self.never or not (self.others or key in self.chosen):
            return False
        if key in self.starts and at < self.starts[key]:
            return False
        self.starts[key] = at
        return True

    def dropped(self, name: str) -> None:
        self.starts.pop(self._name(name), None)


# ----------------------------------------------------------------------------- rows


@dataclass
class Rows:
    """The changes of one or more finished statements, as events for a BINLOG statement."""

    events: list[bytes] = field(default_factory=list)
    size: int = 0

    def add(self, other: Rows) -> None:
        self.events += other.events
        self.size += other.size


class Assembler:
    """Collects the events of a statement that changed rows, for the databases that take part."""

    def __init__(self, checksum: bool) -> None:
        self.checksum = checksum
        self._maps: dict[int, Event] = {}
        self._rows: list[Event] = []
        self._size = 0

    @property
    def busy(self) -> bool:
        return bool(self._maps or self._rows)

    def add(self, event: Event, wanted: Callable[[str], bool]) -> tuple[Rows | None, bool]:
        """Returns (rows to send, whether the statement ends here)."""
        table = int.from_bytes(event.body[:6], "little")
        if event.type == TABLE_MAP:
            length = event.body[8]
            name = event.body[9 : 9 + length].decode("utf-8", "surrogateescape")
            if wanted(name):
                self._maps[table] = event
            return None, False
        if event.type in PACKED_ROWS:
            event = plain_rows(event) if table in self._maps else event
        ends = bool(struct.unpack_from("<H", event.body, 6)[0] & _END_OF_STATEMENT)
        if table in self._maps:
            self._rows.append(event)
            self._size += len(event.body) + 40
        found = None
        if (ends or self._size >= CHUNK) and self._rows:
            found = self._cut()
        if ends:
            self._maps.clear()
        return found, ends

    def _cut(self) -> Rows:
        """What is there so far, as a statement of its own: a long one is sent in parts."""
        rows = Rows()
        used = {int.from_bytes(e.body[:6], "little") for e in self._rows}
        maps = [e for table, e in self._maps.items() if table in used]
        for event in (*maps, *self._rows):
            if event.type != TABLE_MAP:
                flags = struct.unpack_from("<H", event.body, 6)[0] & ~_END_OF_STATEMENT
                flags |= _END_OF_STATEMENT * (event is self._rows[-1])
                body = event.body[:6] + struct.pack("<H", flags) + event.body[8:]
                event = Event(event.type, event.timestamp, event.server_id, event.flags, 0, body)
            raw = event.packed(self.checksum)
            rows.events.append(raw)
            rows.size += len(raw)
        self._rows, self._size = [], 0
        return rows


# ----------------------------------------------------------------------------- the server


class Sink:
    """Takes what is replayed. This one only looks, to find out beforehand that all will go well."""

    def __init__(self) -> None:
        self.left_out: list[str] = []  # views that could not be created

    def format(self, event: Event, checksum: bool) -> None:
        """The description of the events that follow."""

    def rows(self, rows: Rows) -> None:
        """Changes that belong to the transaction that is open, or that open one."""

    def commit(self) -> None: ...

    def rollback(self) -> None: ...

    def run(self, query: sql.Query, event: Event, statement: sql.Statement) -> None:
        """Run a statement with the settings of its session."""

    def plain(self, text: bytes) -> None:
        """Run a statement inside the open transaction, such as SAVEPOINT."""


class ServerSink(Sink):
    def __init__(
        self,
        conn: Any,
        mariadb: bool,
        before_create: Callable[[str], None],
        explicit_timestamps: bool = False,
    ) -> None:
        super().__init__()
        self.conn, self.mariadb = conn, mariadb
        self.explicit = explicit_timestamps  # explicit_defaults_for_timestamp of MySQL 5.x
        self.before_create = before_create
        self._open = False
        self._settings = b""
        self._collations: dict[int, tuple[str, str]] = {}
        # Settings that servers before 8.0 did not write into the log.
        self.implied: dict[str, object] = {}
        query(conn, "set session sql_log_bin = 0")
        self.version = server_version(conn) or ()
        if self.version >= (8, 0, 13):
            query(conn, "set session sql_require_primary_key = 0")

    def _send(self, statement: bytes) -> None:
        self.conn.query(statement)

    def format(self, event: Event, checksum: bool) -> None:
        self.commit()
        # Flags and the start of a server mean nothing here, and would only confuse.
        body = event.body[:52] + bytes(4) + event.body[56:]
        clean = Event(FORMAT, event.timestamp, event.server_id, 0, 0, body)
        own = checks_itself(clean.packed(False))
        self._send(b"BINLOG '" + base64.b64encode(clean.packed(own)) + b"'")
        self.implied = self._not_in_the_log(written_by(body))
        if self.version >= (5, 6):  # the transactions get no identifiers, or new ones
            self._send(b"SET @@session.gtid_next = 'AUTOMATIC'")

    def _not_in_the_log(self, original: tuple[int, ...] | None) -> dict[str, object]:
        """MySQL 8.0 has other defaults than the servers before it, which its replicas know too."""
        if original is None or original >= (8, 0) or self.version < (5, 7):
            return {}
        implied: dict[str, object] = {"explicit_defaults_for_timestamp": int(self.explicit)}
        if self.version >= (8, 0, 11):
            implied["default_collation_for_utf8mb4"] = "utf8mb4_general_ci"
        return implied

    def rows(self, rows: Rows) -> None:
        if not self._open:
            self._send(b"START TRANSACTION")
            self._open = True
        self._send(b"BINLOG '" + base64.b64encode(b"".join(rows.events)) + b"'")

    def commit(self) -> None:
        if self._open:
            self._send(b"COMMIT")
            self._open = False

    def rollback(self) -> None:
        if self._open:
            self._send(b"ROLLBACK")
            self._open = False

    def plain(self, text: bytes) -> None:
        if not self._open:
            self._send(b"START TRANSACTION")
            self._open = True
        self._send(text)

    def run(self, query: sql.Query, event: Event, statement: sql.Statement) -> None:
        self.commit()
        if statement.kind == sql.DATABASE and statement.verb == "CREATE":
            self.before_create(statement.databases[0])
        self._use(query.database)
        settings = self._session(query)
        if settings != self._settings:
            self._send(settings)
            self._settings = settings
        micros = query.number(128 if self.mariadb else 13) or 0
        fraction = f".{micros:06d}" if micros else ""  # MySQL 5.5 takes whole seconds only
        self._send(f"SET @@session.timestamp = {event.timestamp}{fraction}".encode())
        try:
            self._send(query.sql)
        except self.conn.Error as exc:
            number = exc.args[0]
            if query.error and number == query.error:  # it failed there in the same way
                return
            if statement.what == "VIEW" and number in _VIEW_ERRORS:
                self.left_out.append(".".join(statement.names[0]))
                return
            raise
        self._open = statement.keeps_open

    def _use(self, database: str) -> None:
        """A statement may run in a database that is not here, and name another one."""
        for name in (database, "information_schema"):
            if name:
                try:
                    self._send(f"USE {quote(name)}".encode("utf-8", "surrogateescape"))
                    return
                except self.conn.Error as exc:
                    if exc.args[0] != 1049:
                        raise

    def _session(self, query: sql.Query) -> bytes:
        flags = query.number(0) or 0
        client, connection, server = struct.unpack("<HHH", query.settings.get(4, b"\x2d\0" * 3))
        step = struct.unpack("<HH", query.settings.get(3, b"\1\0\1\0"))
        values: dict[str, object] = {
            "foreign_key_checks": int(not flags & 1 << 26),
            "unique_checks": int(not flags & 1 << 27),
            "sql_auto_is_null": int(bool(flags & 1 << 14)),
            "sql_mode": self._sql_mode(query.number(1) or 0),
            "auto_increment_increment": step[0],
            "auto_increment_offset": step[1],
            "character_set_client": client,
            "collation_connection": connection,
            "collation_server": server,
            "collation_database": query.number(8) or "DEFAULT",
            "lc_time_names": query.number(7) or 0,
        }
        zone = query.settings.get(5, b"").decode("ascii", "replace")
        values["time_zone"] = f"'{zone}'" if re.fullmatch(r"[\w/+:-]+", zone) else "DEFAULT"
        if self.mariadb:
            values |= self._mariadb_session(query, flags)
            # It does not take the numbers of its newer collations for this one.
            if client in self._known_collations():
                values["character_set_client"] = self._known_collations()[client][0]
        else:
            values |= self.implied
            for name, key in (
                ("explicit_defaults_for_timestamp", 16),
                ("default_collation_for_utf8mb4", 18),
                ("default_table_encryption", 20),
            ):
                if (number := query.number(key)) is not None:
                    values[name] = number
        return ("SET " + ", ".join(f"@@session.{k} = {v}" for k, v in values.items())).encode()

    def _sql_mode(self, mode: int) -> int:
        """Without the modes that MySQL 8.0 does not have any more, and refuses."""
        return mode & ~_GONE_MODES if self.version >= (8, 0) else mode

    def _mariadb_session(self, query: sql.Query, flags: int) -> dict[str, object]:
        values: dict[str, object] = {
            "check_constraint_checks": int(not flags & 1 << 15),
            "explicit_defaults_for_timestamp": int(bool(flags & 1 << 24)),
            "sql_if_exists": int(bool(flags & 1 << 28)),
        }
        raw = query.settings.get(131)
        if raw is not None:
            pairs = [self._collation(n) for n in struct.unpack(f"<{len(raw) // 2}H", raw)[1::2]]
            values["character_set_collations"] = f"'{','.join(filter(None, pairs))}'"
        return values

    def _collation(self, number: int) -> str:
        return "=".join(self._known_collations().get(number, ()))

    def _known_collations(self) -> dict[int, tuple[str, str]]:
        """Number -> (character set, collation)"""
        if not self._collations:
            rows = query(
                self.conn,
                "select id, character_set_name, full_collation_name"
                " from information_schema.collation_character_set_applicability",
            )
            self._collations = {row[0]: (row[1], row[2]) for row in rows}
        return self._collations


# ----------------------------------------------------------------------------- the replay


@dataclass
class Replayed:
    """What was found and done."""

    transactions: int = 0  # with something for the databases that take part
    statements: int = 0
    accounts: int = 0  # statements about users and rights, which are not replayed
    skipped: list[str] = field(default_factory=list)  # others that are not
    left_open: int = 0  # prepared, and not committed until the end
    last: tuple[datetime, Position] | None = None  # the last transaction, whoever it is for
    end: Position | None = None  # after the last whole transaction
    reached: Position | None = None  # up to where the log was read
    found: bool = False  # something begins at the goal or after it, so the log reaches it
    biggest: int = 0
    created: list[str] = field(default_factory=list)


class Replayer:
    """Reads the log from one position to the goal, and gives what matters to a Sink."""

    def __init__(self, series: Series, selection: Selection, sink: Sink, mariadb: bool) -> None:
        self.series, self.selection, self.sink = series, selection, sink
        self.mariadb = mariadb
        self.result = Replayed()
        self._checksum = False
        # Before 8.0, MySQL writes the time of a commit at its end only, in whole seconds, and
        # 5.5 and 5.6 have nothing that announces a transaction.
        self._old = False
        self._moment: datetime | None = None
        self._assembler = Assembler(False)
        self._begin()
        self._batch = Rows()  # of finished transactions, not sent yet
        self._batched = 0
        self._prepared: dict[bytes, list[Event]] = {}

    def _begin(self, event: Event | None = None) -> None:
        self._group = event
        if self._old and self._moment:  # it may turn out to be too late
            skipped, created = [*self.result.skipped], [*self.result.created]
            self._before = replace(self.result, skipped=skipped, created=created)
        self._explicit = False  # BEGIN was seen
        self._standalone = False  # MariaDB: one statement and nothing else
        self._ignore = False
        self._held: list[Event] | None = None  # rows of a transaction that is only prepared
        self._mine = Rows()
        self._direct = False  # a part of this transaction was sent already
        self._touched = False
        if event and event.type == MARIADB_GTID:
            flags = event.body[12]
            self._standalone = bool(flags & _STANDALONE)
            if flags & _PREPARED_XA:
                self._held = []
            self._ignore = self._is_half_an_alter(event.body, flags)

    @staticmethod
    def _is_half_an_alter(body: bytes, flags: int) -> bool:
        """With binlog_alter_two_phase, a long ALTER is in the log twice; the second one counts."""
        at = 13
        if flags & 2:  # a number for the group commit
            at += 8
        if flags & (_PREPARED_XA | 128) and len(body) >= at + 6:
            at += 6 + body[at + 4] + body[at + 5]
        if len(body) <= at or body[at] == 0:
            return False
        return bool(body[at] & (_START_ALTER | _ROLLBACK_ALTER))

    def run(self, start: Position, goal: Goal) -> Replayed:
        try:
            self._read(start, goal)
        except _TooLate:  # forget what was found in it
            self.result = replace(self._before, found=True, reached=self.result.reached)
        self._unfinished()
        self._flush()
        self.sink.commit()
        self.result.left_open = len(self._prepared)
        return self.result

    def _read(self, start: Position, goal: Goal) -> None:
        said = time.monotonic()
        self._moment = moment = goal.time
        if moment and self.mariadb:  # nobody can tell what was first within a second
            moment = moment.replace(microsecond=0)
        for event in self._events(start, goal.position):
            if event.type in GTIDS or self._begins(event):
                self._unfinished()
                late = moment and not self._old and committed_at(event) >= moment
                if late or (goal.position and event.at >= goal.position):
                    self.result.found = True
                    break
                self._begin(event)
            elif goal.position and event.at >= goal.position:
                if self._group and event.type != FORMAT:
                    raise BinlogError(
                        f"{goal.position} is in the middle of a transaction, which begins at "
                        f"{self._group.at}; choose that position, or the end of it"
                    )
                self.result.found = True
                break
            self._event(event)
            if time.monotonic() - said > 30:
                said = time.monotonic()
                until = self.result.last[0] if self.result.last else ""
                log.info("  at %s %s", event.at, until)

    def _begins(self, event: Event) -> bool:
        return self._old and self._group is None and event.type == QUERY

    def _ends(self, event: Event) -> None:
        """Called before anything of a transaction is counted or sent for good."""
        if self._old and self._moment and self._when(event) >= self._moment.replace(microsecond=0):
            raise _TooLate

    def _when(self, last: Event) -> datetime:
        return EPOCH + timedelta(seconds=last.timestamp) if self._old else committed_at(self._group)

    def _events(self, start: Position, stop: Position | None) -> Iterator[Event]:
        for event in self.series.events(start):
            if stop and event.at < stop < event.after:
                raise BinlogError(
                    f"{stop} is in the middle of what is written at {event.at}; choose the "
                    "beginning or the end of a transaction"
                )
            if event.at >= start:
                self.result.reached = event.after
            if event.type == TRANSACTION_PAYLOAD:
                yield from payload_events(event)
                self.result.end = event.after if self._group is None else self.result.end
            else:
                yield event

    # -- one event

    def _event(self, event: Event) -> None:
        kind = event.type
        if kind == FORMAT:
            self._flush()
            self._checksum = _has_checksums(self.series, event)
            self._assembler = Assembler(self._checksum)
            version = None if self.mariadb else written_by(event.body)
            self._old = version is not None and version < (8, 0)
            self.sink.format(event, self._checksum)
        elif kind == INCIDENT:
            raise BinlogError(f"the server says that its log has a gap at {event.at}")
        elif self._group is None or self._ignore:
            if kind in (QUERY, QUERY_PACKED, XID) and self._ignore:
                self._end(event)
        elif kind == TABLE_MAP or kind in ROWS or kind in PACKED_ROWS:
            if self._held is not None:
                self._held.append(event)
            else:
                self._row(event, self._group.at)
        elif kind == XID:
            self._commit(event)
        elif kind == XA_PREPARE:
            self._prepare(event)
        elif kind in (QUERY, QUERY_PACKED):
            self._query(event)

    def _row(self, event: Event, at: Position) -> None:
        rows, _ = self._assembler.add(event, lambda name: self.selection.has(name, at))
        if not rows:
            return
        self._touched = True
        self.result.biggest = max(self.result.biggest, *map(len, rows.events))
        self._mine.add(rows)
        if self._mine.size >= CHUNK:
            self._send_mine()

    def _send_mine(self) -> None:
        """Send what this transaction has so far. It must not share one with those before it."""
        if not self._direct:
            self._flush()
            self.sink.commit()
            self._direct = True
        if self._mine.events:
            self.sink.rows(self._mine)
            self._mine = Rows()

    def _flush(self) -> None:
        if self._batch.events:
            self.sink.rows(self._batch)
            self.sink.commit()
            self._batch, self._batched = Rows(), 0

    def _commit(self, event: Event) -> None:
        self._ends(event)
        if self._direct:
            self._send_mine()
            self.sink.commit()
        elif self._mine.events:
            # Many small transactions go in one: nobody looks before all of them are there.
            self._batch.add(self._mine)
            if self._batch.size >= CHUNK or len(self._batch.events) >= 5000:
                self._flush()
        self._end(event)

    def _end(self, event: Event) -> None:
        if self._group:
            self.result.transactions += self._touched
            self.result.last = (self._when(event), self._group.at)
        self._group = None
        self._ignore = False
        if event.size:
            self.result.end = event.after

    def _unfinished(self) -> None:
        """A transaction without an end: the log was cut off there."""
        if self._group and self._direct:
            self.sink.rollback()
        self._group = None

    # -- transactions of a transaction manager

    def _prepare(self, event: Event) -> None:
        self._ends(event)
        one_phase, form, first, second = struct.unpack_from("<BIII", event.body)
        name = event.body[13 : 13 + first + second]
        if one_phase:
            for held in self._held or []:
                self._row(held, self._group.at)
            self._commit(event)
            return
        self._prepared[struct.pack("<III", form, first, second) + name] = self._held or []
        self._end(event)

    def _finish_xa(self, event: Event, text: str) -> None:
        key = _xa_key(text)
        self._ends(event)
        held = self._prepared.pop(key, None)
        if not text.upper().startswith("XA COMMIT"):
            self._end(event)
            return
        if held is None:
            raise BinlogError(
                f"the XA transaction that is committed at {event.at} was prepared before this "
                "backup was made, so its changes are neither in the backup nor in the log after "
                "it; start from an older backup"
            )
        for row in held:  # what counts is the moment of the commit
            self._row(row, self._group.at)
        self._commit(event)

    # -- statements

    def _query(self, event: Event) -> None:
        parsed = sql.parse_query(event, self.mariadb)
        if parsed.sql == b"BEGIN":
            self._explicit = True
            return
        if parsed.sql == b"COMMIT":
            self._commit(event)
            return
        statement = parsed.statement()
        if statement.kind == sql.TRANSACTION:
            self._control(event, parsed, statement)
            return
        if not self._explicit:
            self._ends(event)
        self._statement(event, parsed, statement)
        inside = self._explicit or (self.mariadb and not self._standalone)
        if not inside:
            self._end(event)

    def _control(self, event: Event, parsed: sql.Query, statement: sql.Statement) -> None:
        text = parsed.text
        if statement.verb == "XA":
            second = text.split()[1].upper()
            if second in ("START", "BEGIN"):
                self._held = []
            elif second in ("COMMIT", "ROLLBACK"):
                self._finish_xa(event, text)
            return
        if statement.verb == "ROLLBACK" and len(text.split()) == 1:
            self._ends(event)
            if self._touched:  # there may be tables that know no transactions
                self._send_mine()
                self.sink.rollback()
            self._end(event)
            return
        if self._touched or statement.verb == "SAVEPOINT":
            self._send_mine()
            self.sink.plain(parsed.sql)

    def _statement(self, event: Event, parsed: sql.Query, statement: sql.Statement) -> None:
        at = self._group.at
        if statement.kind == sql.UPKEEP or statement.temporary:
            return
        if statement.kind == sql.ACCOUNT:
            self.result.accounts += 1
            return
        if statement.kind == sql.SERVER:
            if statement.what == "TABLESPACE" and not statement.path:
                self._run(event, parsed, statement)
            else:
                self._skip(statement, at)
            return
        if statement.kind == sql.DATABASE:
            name = statement.databases[0]
            if statement.verb == "CREATE":
                if self.selection.created(name, at):
                    self.result.created.append(name)
                    self._run(event, parsed, statement)
            elif self.selection.has(name, at):
                self._run(event, parsed, statement)
                if statement.verb == "DROP":
                    self.selection.dropped(name)
            return
        ours = [name for name in statement.databases if self.selection.has(name, at)]
        if not ours:
            return
        if statement.kind == sql.CHANGE:
            raise BinlogError(
                f"at {at}, rows were changed by a statement ({statement.verb}) that is in the log "
                "as text. It cannot be replayed safely: binlog_format was not ROW"
            )
        if statement.imports:
            raise BinlogError(
                f"at {at}, the file of a table was imported (ALTER TABLE ... IMPORT TABLESPACE). "
                "What was in it is not in the log; start from a newer backup"
            )
        if len(ours) < len(statement.databases):
            parsed = self._only(ours, parsed, statement, at)
        self._run(event, parsed, statement)

    def _only(
        self, ours: list[str], parsed: sql.Query, statement: sql.Statement, at: Position
    ) -> sql.Query:
        """The statement for some of its databases."""
        others = [name for name in statement.databases if name not in ours]
        if statement.verb != "DROP":
            raise BinlogError(
                f"at {at}, {statement.verb} {statement.what} moves something between "
                f"{', '.join(ours)} and {', '.join(others)}, which is not being recovered at that "
                "point; start from another backup, or recover both"
            )
        names = ", ".join(f"{quote(db)}.{quote(t)}" for db, t in statement.names if db in ours)
        text = f"DROP {statement.what} IF EXISTS {names}".encode(parsed.encoding, "surrogateescape")
        return sql.Query(parsed.database, text, parsed.error, parsed.settings)

    def _skip(self, statement: sql.Statement, at: Position) -> None:
        self.result.skipped.append(f"{statement.verb} {statement.what}".strip() + f" at {at}")

    def _run(self, event: Event, parsed: sql.Query, statement: sql.Statement) -> None:
        self._flush()
        if self._mine.events or self._direct:
            self._send_mine()
        self.result.statements += 1
        self._touched = True
        try:
            self.sink.run(parsed, event, statement)
        except BinlogError:
            raise
        except Exception as exc:
            if not hasattr(exc, "args") or not exc.args or not isinstance(exc.args[0], int):
                raise
            text = " ".join(parsed.text.split())[:200]
            raise BinlogError(f"at {self._group.at}: {exc.args[-1]} ({text})") from exc
        if statement.keeps_open:
            self._direct = True


def _has_checksums(series: Series, event: Event) -> bool:
    """The last byte of a format description, before its own checksum, tells."""
    return bool(event.body) and event.body[-1] == 1


_XID = re.compile(r"XA\s+\w+\s+(.*)$", re.I | re.S)


def _xa_key(text: str) -> bytes:
    """The key of `XA COMMIT X'7831',X'62',7`, as a prepare event has it."""
    parts = [part.strip() for part in _XID.match(text.strip())[1].split(",")]

    def value(part: str) -> bytes:
        found = re.fullmatch(r"[xX]'([0-9A-Fa-f]*)'", part)
        return bytes.fromhex(found[1]) if found else part.strip("'\"").encode()

    first = value(parts[0])
    second = value(parts[1]) if len(parts) > 1 else b""
    form = int(re.match(r"\d+", parts[2])[0]) if len(parts) > 2 else 1
    return struct.pack("<III", form, len(first), len(second)) + first + second
