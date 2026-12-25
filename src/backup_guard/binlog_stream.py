"""Reads the binary log from a server, in the way that a replica does."""

from __future__ import annotations

import struct
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from .binlog import (
    ARTIFICIAL,
    FIRST,
    FORMAT,
    HEADER_SIZE,
    HEARTBEAT,
    HEARTBEAT_V2,
    ROTATE,
    START_ENCRYPTION,
    BinlogError,
    Mark,
    Position,
    mariadb_name,
    read_event,
    split_header,
    uses_checksums,
)
from .config import SourceConfig
from .mysqltools import Endpoint, query, source_endpoint

_DUMP = 0x12  # COM_BINLOG_DUMP
_NOTHING_MORE = 1  # flags: end when everything has been sent, instead of waiting for more
_ANNOTATIONS = 2  # MariaDB leaves out events with the text of statements without this
HEARTBEAT_EVERY = 5
# The server is silent for no longer than between two heartbeats, unless the connection is dead.
_SILENCE = 60


@dataclass
class ServerLog:
    """What a server says about its binary log."""

    server: str  # the name of its archive
    mariadb: bool
    format: str
    keep_seconds: int
    encrypted: bool
    supported: bool
    sizes: dict[str, int]  # of all files, oldest first

    def problem(self) -> str | None:
        if not self.sizes:
            return "the server writes no binary log; start it with --log-bin"
        if self.format != "ROW":
            return (
                f"binlog_format is {self.format}. Recovery needs the rows that were changed, not "
                "the statements that did it: set binlog_format = ROW on the server"
            )
        if not self.supported:
            return "binlog_storage_engine is set, and this kind of log is not supported yet"
        if self.encrypted:
            return "encrypt_binlog is on, and encrypted binary logs of MariaDB are not supported"
        return None


def _one(conn: Any, variable: str, default: object = None) -> Any:
    rows = query(conn, "show global variables where variable_name = %s", variable)
    return rows[0][1] if rows else default


def server_position(conn: Any) -> Position | None:
    """Where the server is writing now."""
    info = conn.get_server_info()
    mariadb = "MariaDB" in info
    major, minor = (int(part) for part in info.split("-")[0].split(".")[:2])
    old = mariadb or (major, minor) < (8, 4)
    rows = query(conn, "show master status" if old else "show binary log status")
    return Position.of(rows[0][0], int(rows[0][1])) if rows else None


def look_at(conn: Any, source: SourceConfig) -> ServerLog:
    mariadb = "MariaDB" in conn.get_server_info()
    enabled = _one(conn, "log_bin") == "ON"
    keep = _one(conn, "binlog_expire_logs_seconds")
    if keep is None:  # MariaDB before 10.6
        keep = float(_one(conn, "expire_logs_days", 0)) * 86400
    return ServerLog(
        server=mariadb_name(source.key) if mariadb else _one(conn, "server_uuid"),
        mariadb=mariadb,
        format=_one(conn, "binlog_format", "ROW"),
        keep_seconds=int(float(keep)),
        encrypted=mariadb and _one(conn, "encrypt_binlog") == "ON",
        supported=not _one(conn, "binlog_storage_engine"),
        sizes={row[0]: int(row[1]) for row in query(conn, "show binary logs")} if enabled else {},
    )


class Stream:
    """The events of a server from one position on.

    Events that are not in the file are left out, and those that are have to fit: what comes from
    here can be written one after the other and gives the same bytes as the server's file.
    """

    def __init__(
        self, conn: Any, log: ServerLog, start: Position, server_id: int = 0, wait: bool = True
    ) -> None:
        self.conn, self.log = conn, log
        self.file, self.offset = start.file, start.offset
        flags = (0 if wait else _NOTHING_MORE) | (_ANNOTATIONS if log.mariadb else 0)
        conn._read_timeout = _SILENCE
        pause = HEARTBEAT_EVERY * 10**9
        query(
            conn,
            # We can take events with checksums, and the server sends what it has.
            "set @master_binlog_checksum = 'CRC32', @source_binlog_checksum = 'CRC32',"
            f" @master_heartbeat_period = {pause}, @source_heartbeat_period = {pause},"
            " @mariadb_slave_capability = 4",
        )
        # The protocol has 32 bits for the position. Beyond that, read the file again and skip.
        asked = start.offset if start.offset < 2**32 else FIRST
        self._skip_to = start.offset
        self._at = asked
        body = struct.pack("<IHI", asked, flags, server_id) + start.file.encode()
        conn._execute_command(_DUMP, body)

    def __iter__(self) -> Iterator[tuple[str | None, int, bytes]]:
        """(file, position of the event, event). When the server is idle, (None, 0, b"")."""
        known = True
        while True:
            packet = self.conn._read_packet().get_all_data()
            if packet[0] == 0xFE and len(packet) < 9:
                return
            raw = packet[1:]
            timestamp, kind, _, _, end, flags = split_header(raw)
            if kind in (HEARTBEAT, HEARTBEAT_V2):
                yield None, 0, b""
                continue
            if kind == ROTATE and (flags & ARTIFICIAL or not timestamp):
                self._turn(raw)
                continue
            if flags & ARTIFICIAL:
                continue
            if kind == FORMAT:
                known = uses_checksums(raw)
                if self._at != FIRST:
                    continue  # sent before anything else, but not from this position
            if kind == START_ENCRYPTION:
                raise BinlogError("the server encrypts its binary log, which is not supported")
            read_event(raw, known or kind == FORMAT, Position.of(self.file, self._at))
            at, self._at = self._at, self._at + len(raw)
            if end and end != self._at & 0xFFFFFFFF:
                raise BinlogError(
                    f"{self.file}: the server sent the event before {end}, not the one at {at}"
                )
            if at >= self._skip_to:
                self.offset = self._at
                yield self.file, at, raw

    def _turn(self, raw: bytes) -> None:
        """The server goes on with another file. The first of these only confirms the start."""
        try:  # these are made up, with or without a checksum, whatever the file has
            body = read_event(raw, True).body
        except BinlogError:
            body = read_event(raw, False).body
        offset = struct.unpack_from("<Q", body)[0]
        file = body[8:].decode()
        if (file, offset) == (self.file, self._at):
            return
        here, there = Position.of(self.file, FIRST), Position.of(file, offset)
        if there.number != here.number + 1 or offset != FIRST:
            raise BinlogError(f"the server went from {self.file}:{self._at} to {there}")
        self.file, self._at, self._skip_to = file, FIRST, FIRST


@contextmanager
def open_stream(
    source: SourceConfig, log: ServerLog, start: Position, server_id: int = 0, wait: bool = True
) -> Iterator[Stream]:
    endpoint: Endpoint = source_endpoint(source)
    with endpoint.connect() as conn:
        try:
            yield Stream(conn, log, start, server_id, wait)
        finally:
            conn._force_close()  # the server is still sending; nobody will read a goodbye


def created(source: SourceConfig, log: ServerLog, file: str) -> int:
    """When the server began a file of its binary log."""
    with open_stream(source, log, Position.of(file, FIRST), wait=False) as stream:
        for _, _, raw in stream:
            if raw and raw[4] == FORMAT and len(raw) > HEADER_SIZE:
                return split_header(raw)[0]
    raise BinlogError(f"cannot read the beginning of {file}")


def mark_here(source: SourceConfig, conn: Any) -> Mark:
    """Where the server is now."""
    log = look_at(conn, source)
    if problem := log.problem():
        raise BinlogError(problem)
    position = server_position(conn)
    return Mark(log.server, created(source, log, position.file), position)
