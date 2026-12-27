"""The binary log of MySQL and MariaDB: its format, and the archive that is kept of it.

    <storage>/binlog/<server>/
        20261225T140500Z/                     one unbroken run of the log, named after its start
            binlog.000012.000000000004.gz     what the server's file holds from this byte on
            binlog.000012.000016777301.gz     and so on
            binlog.000013.000000000004.gz
            binlog.000013.000000000713.part   what has been received since, not packed yet

The pieces of one file put together give the server's own file, byte for byte:

    gunzip -c binlog.000012.*.gz > binlog.000012

so mysqlbinlog and mariadb-binlog can read them, and nothing here is needed for it. Each piece
says in its name where it belongs, so a hole shows, and every event in it has a checksum.

When local backups are encrypted, `.age` is added to the names of finished pieces, and what has to
be known about them without the secret key is in sealed.jsonl next to them. A `.part` is readable.

A file is over when its last event says so, or when an empty piece follows. That happens after a
crash of the server, which has no time to write such an event.

When something is missing between two files, a new run begins, in a new folder. Nothing ever joins
two of them: a backup goes on only within the run that its position belongs to.
"""

from __future__ import annotations

import gzip
import hashlib
import logging
import os
import re
import shutil
import struct
import zlib
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import cached_property
from pathlib import Path
from typing import IO, Any

from .config import Config
from .crypto import SUFFIX, NoKey, is_sealed, open_gzip
from .manifest import Run, from_iso, load_state
from .sealed import Sealer, changed_since, drop_facts, facts, only_facts, seal_log_file

log = logging.getLogger(__name__)

BINLOG_DIR = "binlog"
DAMAGED = ".damaged"
RECEIVER_STATE = "binlog-receiver"
MOMENT_TEST = "restore-test.binlog"
MAGIC = b"\xfebin"
FIRST = 4  # where the first event of a file is

_HEADER = struct.Struct("<IBIIIH")
HEADER_SIZE = _HEADER.size

# Types of events. Numbers from 160 on are MariaDB's own.
QUERY, STOP, ROTATE, INTVAR = 2, 3, 4, 5
FORMAT, XID, TABLE_MAP = 15, 16, 19
INCIDENT, HEARTBEAT = 26, 27
GTID, ANONYMOUS_GTID, XA_PREPARE = 33, 34, 38
TRANSACTION_PAYLOAD, HEARTBEAT_V2, TAGGED_GTID = 40, 41, 42
MARIADB_GTID, START_ENCRYPTION, QUERY_PACKED = 162, 164, 165
GTIDS = (GTID, ANONYMOUS_GTID, TAGGED_GTID, MARIADB_GTID)
ROWS = (23, 24, 25, 30, 31, 32, 39)
# What log_bin_compress of MariaDB makes of the types above.
PACKED_ROWS = {166: 23, 167: 24, 168: 25, 169: 30, 170: 31, 171: 32}

IN_USE = 1  # flags: the server has this file open
ARTIFICIAL = 0x20  # made up for a replica, not in the file

# Names that begin with a dot are files that are still being written.
_PIECE = re.compile(
    r"(?P<file>[^./\0][^/\0]*\.(?P<number>\d{6,}))\.(?P<start>\d{12,})\.(?P<kind>gz\.age|gz|part)"
)
_SERIES = re.compile(r"\d{8}T\d{6}Z")
_SERVER = re.compile(r"[0-9a-f-]{12,36}")


class BinlogError(Exception):
    """The binary log is missing, damaged, or cannot be used."""


# ----------------------------------------------------------------------------- events


@dataclass(frozen=True)
class Position:
    """A place in the binary log of one server. Later places compare as greater."""

    number: int
    offset: int
    file: str

    @classmethod
    def of(cls, file: str, offset: int) -> Position:
        match = re.fullmatch(r"[^/\0]+\.(\d{6,})", file)
        if not match:
            raise BinlogError(f"not the name of a binary log file: {file!r}")
        return cls(int(match[1]), int(offset), file)

    def __str__(self) -> str:
        return f"{self.file}:{self.offset}"

    def _key(self) -> tuple[int, int]:
        return self.number, self.offset

    def __lt__(self, other: Position) -> bool:
        return self._key() < other._key()

    def __le__(self, other: Position) -> bool:
        return self._key() <= other._key()


@dataclass
class Event:
    """One event, without its checksum."""

    type: int
    timestamp: int
    server_id: int
    flags: int
    end: int  # the position after it, as the server wrote it; only 32 bits, and 0 when unknown
    body: bytes
    at: Position | None = None
    size: int = 0  # in the file

    @property
    def after(self) -> Position:
        """The position after it."""
        return Position(self.at.number, self.at.offset + self.size, self.at.file)

    def packed(self, checksum: bool) -> bytes:
        """The event as it is in a file."""
        length = HEADER_SIZE + len(self.body) + 4 * checksum
        raw = _HEADER.pack(self.timestamp, self.type, self.server_id, length, self.end, self.flags)
        raw += self.body
        return raw + struct.pack("<I", zlib.crc32(raw)) if checksum else raw


def split_header(raw: bytes) -> tuple[int, int, int, int, int, int]:
    """(timestamp, type, server id, length, position after it, flags)"""
    return _HEADER.unpack_from(raw)


def written_by(body: bytes) -> tuple[int, ...] | None:
    """The version of the MySQL server in a format description. None for MariaDB."""
    text = body[2:52].rstrip(b"\0").decode("latin-1")
    match = re.match(r"(\d+)\.(\d+)\.(\d+)", text)
    return tuple(map(int, match.groups())) if match and "MariaDB" not in text else None


def checks_itself(format_event: bytes) -> bool:
    """Whether a format description ends with a checksum. Before MySQL 5.6.1, there were none."""
    version = written_by(format_event[HEADER_SIZE:])
    return version is None or version >= (5, 6, 1)


def uses_checksums(format_event: bytes) -> bool:
    """Whether the events after this format description end with a checksum."""
    if not checks_itself(format_event) or len(format_event) <= HEADER_SIZE + 5:
        return False
    return format_event[-5] == 1


def read_event(raw: bytes, checksum: bool, at: Position | None = None) -> Event:
    """Take an event apart, and compare its checksum."""
    timestamp, kind, server_id, length, end, flags = _HEADER.unpack_from(raw)
    if length != len(raw):
        raise BinlogError(f"the event at {at} says {length} bytes and has {len(raw)}")
    if not checksum:
        return Event(kind, timestamp, server_id, flags, end, raw[HEADER_SIZE:], at, length)
    covered = raw[:-4]
    if kind == FORMAT and flags & IN_USE:  # not set yet when the checksum was made
        covered = raw[:17] + struct.pack("<H", flags & ~IN_USE) + raw[19:-4]
    if zlib.crc32(covered) != struct.unpack("<I", raw[-4:])[0]:
        raise BinlogError(f"the event at {at} does not match its checksum")
    return Event(kind, timestamp, server_id, flags, end, raw[HEADER_SIZE:-4], at, length)


# ----------------------------------------------------------------------------- pieces


@dataclass(frozen=True)
class Piece:
    path: Path
    file: str
    number: int
    start: int
    packed: bool

    @classmethod
    def of(cls, path: Path) -> Piece | None:
        match = _PIECE.fullmatch(path.name)
        if not match:
            return None
        packed = match["kind"] != "part"
        return cls(path, match["file"], int(match["number"]), int(match["start"]), packed)

    @property
    def key(self) -> tuple[int, int]:
        return self.number, self.start

    def open(self) -> IO[bytes]:
        return open_gzip(self.path) if self.packed else self.path.open("rb")

    @property
    def length(self) -> int:
        """Bytes in it, unpacked. gzip writes that at the end of a file."""
        if not self.packed:
            return self.path.stat().st_size
        if is_sealed(self.path):
            return self.facts["length"]
        with self.path.open("rb") as fh:
            fh.seek(-4, os.SEEK_END)
            return struct.unpack("<I", fh.read(4))[0]

    @property
    def facts(self) -> dict[str, Any]:
        """length, created (of a first piece), last and last_at (type and time of the last event).

        For an encrypted piece they were written down, so this needs no key.
        """
        known = facts(self.path) if is_sealed(self.path) else {}
        return known if "length" in known else self.look()

    def look(self) -> dict[str, Any]:
        """Read all of it to find the same out."""
        found: dict[str, Any] = {"length": 0}
        try:
            with self.open() as fh:
                if not fh.peek(1):
                    return found
                for offset, raw in _walk(self, fh):
                    timestamp, kind, *_ = split_header(raw)
                    if offset == FIRST:
                        found["created"] = timestamp
                    found.update(last=kind, last_at=timestamp, length=fh.tell())
        except (EOFError, zlib.error, gzip.BadGzipFile) as exc:
            raise BinlogError(f"{self.path.name}: damaged: {exc}") from exc
        return found

    @property
    def end(self) -> int:
        """The position in the server's file after this piece."""
        length = self.length
        return length if self.start == FIRST and length else self.start + length


def piece_name(file: str, start: int, kind: str = "gz") -> str:
    return f"{file}.{start:012d}.{kind}"


def is_piece(name: str) -> bool:
    """A finished piece with the folder of its run: the name of its off-site copy."""
    series, _, piece = name.partition("/")
    match = _PIECE.fullmatch(piece)
    return bool(_SERIES.fullmatch(series) and match and match["kind"] == "gz")


def series_name(created: int) -> str:
    return datetime.fromtimestamp(created, timezone.utc).strftime("%Y%m%dT%H%M%SZ")


class _Walker:
    """Cuts a stream of bytes into events."""

    def __init__(self, fh: IO[bytes], offset: int, name: str) -> None:
        self.fh, self.offset, self.name = fh, offset, name

    def __iter__(self) -> Iterator[tuple[int, bytes]]:
        while True:
            header = self._read(HEADER_SIZE)
            if not header:
                return
            length = _HEADER.unpack(header)[3] if len(header) == HEADER_SIZE else 0
            if length < HEADER_SIZE:
                raise BinlogError(f"{self.name}: no event at byte {self.offset}")
            rest = self._read(length - HEADER_SIZE)
            if len(rest) < length - HEADER_SIZE:
                raise BinlogError(f"{self.name}: the event at byte {self.offset} is cut off")
            yield self.offset, header + rest
            self.offset += length

    def _read(self, size: int) -> bytes:
        try:
            return self.fh.read(size)
        except (EOFError, zlib.error, gzip.BadGzipFile) as exc:
            raise BinlogError(f"{self.name}: damaged: {exc}") from exc


def _walk(piece: Piece, fh: IO[bytes]) -> _Walker:
    if piece.start == FIRST:
        try:
            magic = fh.read(4)
        except (EOFError, zlib.error, gzip.BadGzipFile) as exc:
            raise BinlogError(f"{piece.path.name}: damaged: {exc}") from exc
        if magic != MAGIC:
            raise BinlogError(f"{piece.path.name}: does not begin like a binary log")
    return _Walker(fh, piece.start, piece.path.name)


def whole_events(piece: Piece) -> tuple[int, int, bytes]:
    """For a piece that a killed process left: (bytes to keep, position after them, last event)."""
    kept, end, last = 0, piece.start, b""
    with piece.open() as fh:
        try:
            for offset, raw in _walk(piece, fh):
                end, last = offset + len(raw), raw
                kept = fh.tell()
        except BinlogError:
            pass
    return kept, end, last


def check_piece(path: Path, checksum: bool | None = None) -> bool | None:
    """Read a finished piece to its end. Raises BinlogError when its content is wrong.

    Only the first piece of a file says whether there are checksums. That is what this returns, and
    what it wants to know for the pieces after it.
    """
    piece = Piece.of(path)
    if piece is None:
        raise BinlogError(f"{path.name}: not a piece of a binary log")
    with piece.open() as fh:
        try:
            if not fh.peek(1):  # the mark of the end of a file
                return checksum
        except (EOFError, zlib.error, gzip.BadGzipFile) as exc:
            raise BinlogError(f"{path.name}: damaged: {exc}") from exc
        for offset, raw in _walk(piece, fh):
            if raw[4] == FORMAT:
                checksum = uses_checksums(raw)
            if checksum is not None:
                try:
                    read_event(
                        raw,
                        checks_itself(raw) if raw[4] == FORMAT else checksum,
                        Position(piece.number, offset, piece.file),
                    )
                except BinlogError as exc:
                    raise BinlogError(f"{path.name}: {exc}") from exc
    return checksum


# ----------------------------------------------------------------------------- the archive


class Series:
    """One unbroken run of the binary log."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.name = folder.name
        found: dict[tuple[int, int], Piece] = {}
        self.damaged: list[tuple[int, int, str]] = []
        # Packing replaces a .part by a .gz, so for a moment there are both.
        for name in sorted(os.listdir(folder), reverse=True):
            if piece := Piece.of(folder / name):
                found[piece.key] = piece
            elif piece := Piece.of(folder / name.removesuffix(DAMAGED)):
                self.damaged.append((*piece.key, piece.file))
        self.pieces = [found[key] for key in sorted(found)]
        # What was received again takes the place of the damaged piece.
        self.damaged = [d for d in self.damaged if d[:2] not in found]

    def __bool__(self) -> bool:
        return bool(self.pieces)

    @property
    def first(self) -> Piece:
        return self.pieces[0]

    @property
    def last(self) -> Piece:
        return self.pieces[-1]

    @cached_property
    def files(self) -> dict[int, list[Piece]]:
        files: dict[int, list[Piece]] = {}
        for piece in self.pieces:
            files.setdefault(piece.number, []).append(piece)
        return files

    def created(self, number: int) -> int | None:
        """When the server began this file. That tells apart two files of the same name."""
        pieces = self.files.get(number)
        if not pieces or pieces[0].start != FIRST:
            return None
        if is_sealed(pieces[0].path) and "created" in (known := facts(pieces[0].path)):
            return known["created"]
        try:
            with pieces[0].open() as fh:
                for _, raw in _walk(pieces[0], fh):
                    return split_header(raw)[0]
        except (BinlogError, NoKey, OSError):
            pass
        return None

    def raw_events(self, start: Position) -> Iterator[tuple[Position, bytes]]:
        """Every event from `start` on, up to the end or the first hole, as it is in the file.

        The format description of the first file always comes first, whatever `start` says.
        """
        number, offset = start.number, start.offset
        while pieces := self.files.get(number):
            expected, over = FIRST, False
            for piece, after in zip(pieces, [*pieces[1:], None], strict=True):
                if piece.start != expected:
                    raise BinlogError(f"{piece.file}: byte {expected} to {piece.start} is missing")
                skip = after is not None and after.start <= offset
                if not skip or piece.start == FIRST:
                    over = piece.packed and not piece.length
                    for at, raw in self._walk(piece):
                        kind, expected = raw[4], at + len(raw)
                        if at >= offset or kind == FORMAT:
                            yield Position(number, at, piece.file), raw
                        over = kind in (ROTATE, STOP)
                        if skip:
                            break
                if skip:
                    expected = after.start
            if not over:
                if number + 1 in self.files:
                    raise BinlogError(f"{pieces[0].file}: byte {expected} and later are missing")
                return
            number, offset = number + 1, FIRST

    def _walk(self, piece: Piece) -> Iterator[tuple[int, bytes]]:
        try:
            fh = piece.open()
        except FileNotFoundError:  # it was packed a moment ago
            packed = piece.path.with_name(piece_name(piece.file, piece.start))
            if not packed.exists():
                packed = packed.with_name(f"{packed.name}{SUFFIX}")
            piece = Piece.of(packed)
            fh = piece.open()
        with fh:
            if piece.packed and not piece.length:
                return
            try:
                yield from _walk(piece, fh)
            except BinlogError:
                if piece.packed:
                    raise
                # The receiver is in the middle of writing the next event.

    def events(self, start: Position) -> Iterator[Event]:
        checksum = False
        for at, raw in self.raw_events(start):
            if raw[4] == FORMAT:
                checksum = uses_checksums(raw)
            yield read_event(raw, checks_itself(raw) if raw[4] == FORMAT else checksum, at)

    def hole(self, after: Position | None = None) -> str | None:
        """The first place, in the file of `after` or later, where something is missing."""
        found = [(number, start, file) for number, start, file in self.damaged]
        previous: Piece | None = None
        for piece in self.pieces:
            if previous and previous.number == piece.number:
                try:
                    end = previous.end
                except NoKey:  # sealed.jsonl is lost, and without the key nobody can tell
                    end = previous.start
                if end != piece.start:
                    found.append((piece.number, end, piece.file))
            else:
                if piece.start != FIRST:
                    found.append((piece.number, FIRST, piece.file))
                if previous and piece.number != previous.number + 1:
                    found.append((previous.number + 1, FIRST, _next_file(previous.file)))
            previous = piece
        places = [Position(*place) for place in found]
        return next((str(p) for p in sorted(places) if not after or p.number >= after.number), None)


def _next_file(file: str) -> str:
    base, _, number = file.rpartition(".")
    return f"{base}.{int(number) + 1:0{len(number)}d}"


def archive_folder(storage: Path, server: str) -> Path:
    return storage / BINLOG_DIR / server


def archives(storage: Path) -> list[Path]:
    root = storage / BINLOG_DIR
    if not root.is_dir():
        return []
    return sorted(p for p in root.iterdir() if p.is_dir() and _SERVER.fullmatch(p.name))


def all_series(folder: Path) -> list[Series]:
    """Every run in the archive of one server, oldest first."""
    if not folder.is_dir():
        return []
    names = sorted(p for p in folder.iterdir() if p.is_dir() and _SERIES.fullmatch(p.name))
    return [series for series in map(Series, names) if series]


def bytes_on_disk(folder: Path) -> int:
    total = 0
    for series in all_series(folder):
        for piece in series.pieces:
            try:
                total += piece.path.stat().st_size
            except OSError:  # it has just been packed
                continue
    return total


def receiver_state(storage: Path, source_key: str) -> dict[str, Any] | None:
    return load_state(storage, source_key, RECEIVER_STATE)


def covered_until(cfg: Config) -> datetime | None:
    """The moment on the server up to which everything has arrived."""
    state = receiver_state(cfg.backup.storage, cfg.source.key) or {}
    return from_iso(state.get("covered_until"))


def address_name(source_key: str) -> str:
    """MariaDB and MySQL 5.5 have no lasting identifier: the archive is named after the address."""
    return hashlib.sha256(source_key.encode()).hexdigest()[:32]


# ----------------------------------------------------------------------------- backups


@dataclass(frozen=True)
class Mark:
    """A position together with what tells the server's files apart."""

    server: str
    created: int  # when the server began that file
    position: Position

    @classmethod
    def load(cls, info: dict[str, Any]) -> Mark:
        position = Position.of(str(info["file"]), int(info["position"]))
        return cls(str(info["server"]), int(info["created"]), position)

    def dump(self) -> dict[str, Any]:
        return {
            "server": self.server,
            "file": self.position.file,
            "position": self.position.offset,
            "created": self.created,
        }


def run_mark(run: Run) -> Mark | None:
    """Where the binary log goes on after a backup. None when that was not written down."""
    try:
        return Mark.load(run.data["binlog"])
    except (KeyError, TypeError, ValueError, BinlogError):
        return None


def dump_marks(run: Run) -> dict[str, Mark]:
    """The position of each dump: they are made one after the other."""
    marks = {}
    for entry in run.files:
        if entry.get("kind") == "dump":
            try:
                marks[entry["database"]] = Mark.load(entry["binlog"])
            except (KeyError, TypeError, ValueError, BinlogError):
                continue
    return marks


def unplaced(run: Run) -> list[str]:
    """Databases that were dumped without their position."""
    return [f["database"] for f in run.files if f.get("kind") == "dump" and not f.get("binlog")]


def find_series(folder: Path, mark: Mark) -> Series | None:
    """The run that this position belongs to."""
    for series in reversed(all_series(folder)):
        if series.created(mark.position.number) == mark.created:
            return series
    return None


# ----------------------------------------------------------------------------- checking, clean-up


def _check(piece: Piece, checksum: bool | None) -> bool | None:
    """Without the secret key, only the checksum of an encrypted piece can be compared."""
    try:
        return check_piece(piece.path, checksum)
    except NoKey:
        if changed_since(piece.path):
            raise BinlogError(f"{piece.path.name}: checksum does not match") from None
        return None


def _plain_pieces(folder: Path) -> list[Piece]:
    pieces = [piece for series in all_series(folder) for piece in series.pieces]
    return [piece for piece in pieces if piece.packed and not is_sealed(piece.path)]


def unsealed(folder: Path) -> int:
    return len(_plain_pieces(folder))


def seal_archive(folder: Path, sealer: Sealer) -> int:
    """Encrypt what was received before encryption was turned on. Returns the number of pieces."""
    pieces = _plain_pieces(folder)
    for piece in pieces:
        check_piece(piece.path)
        target = piece.path.with_name(f"{piece.path.name}{SUFFIX}")
        seal_log_file(sealer, piece.path, target, **piece.look())
        if sealer.readable:
            check_piece(target)
        piece.path.unlink()
    return len(pieces)


def check_archive(folder: Path) -> list[str]:
    """Read every finished piece again. A damaged one is renamed, so that it counts as missing."""
    problems = []
    for series in all_series(folder):
        packed = [p for p in series.pieces if p.packed]
        checksum = None
        for piece in packed:
            try:
                checksum = _check(piece, None if piece.start == FIRST else checksum)
            except BinlogError as exc:
                log.error("binary log: %s", exc)
                problems.append(str(exc))
                piece.path.rename(piece.path.with_name(piece.path.name + DAMAGED))
            except FileNotFoundError:
                continue
            except OSError as exc:
                problems.append(f"{piece.path.name}: cannot be read: {exc.strerror}")
    return problems


def needed_from(folder: Path, runs: list[Run]) -> tuple[list[tuple[str, int]], str | None]:
    """[(run, file number)] of each backup, or why nothing may be deleted.

    `runs` are all backups that are still there, of every server that shares the storage. The log
    from the start of the oldest one stays, whatever state that backup is in: a damaged backup may
    be the only one that reaches back that far.
    """
    marks: list[tuple[str, int]] = []
    for run in runs:
        if run.status == "unreadable":
            return [], f"the manifest of {run.run_id} cannot be read; no binary log deleted"
        mark = run_mark(run)
        if mark is None or mark.server != folder.name:
            continue
        if series := find_series(folder, mark):
            marks.append((series.name, mark.position.number))
        else:  # its file is older than the archive, or the archive has a hole there
            marks.append((series_name(mark.created), 0))
    if not marks:
        return [], "no backup of this server knows its position yet; no binary log deleted"
    return marks, None


def prune_archive(
    folder: Path, runs: list[Run], dry_run: bool = False
) -> tuple[int, str | None, list[str]]:
    """Returns (number of pieces deleted, reason for deleting nothing, errors)."""
    marks, reason = needed_from(folder, runs)
    if reason:
        return 0, reason, []
    errors, count = [], 0
    every = all_series(folder)
    for series in every:
        gone = []
        for piece in series.pieces:
            if (series.name, piece.number) >= min(marks) or not piece.packed:
                continue
            try:
                if not dry_run:
                    piece.path.unlink()
                    gone.append(piece.path.name)
                count += 1
            except OSError as exc:
                errors.append(f"cannot delete {piece.path.name}: {exc.strerror}")
        drop_facts(series.folder, gone)
        if gone and series is not every[-1] and only_facts(series.folder):
            shutil.rmtree(series.folder)
    if count:
        log.info("%s %d piece(s) of binary log", "would delete" if dry_run else "deleted", count)
    return count, reason, errors
