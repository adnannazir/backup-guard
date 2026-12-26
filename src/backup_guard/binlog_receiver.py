"""Receives the binary log from the server for as long as it runs: `backup-guard receive-binlog`.

This is a replica that only writes down what it is told. It asks for the log from exactly where
the archive ends, so a broken connection or a restart loses nothing.

Unlike with a replication slot, the server does not wait for anyone. It deletes its log after
binlog_expire_logs_seconds, which is 30 days by default for MySQL and never for MariaDB. When this
was down for longer than that, receiving starts anew, and the next backup closes the hole.
"""

from __future__ import annotations

import gzip
import logging
import os
import threading
import time
import zlib
from datetime import datetime, timedelta
from pathlib import Path
from typing import IO, Any

from .backup import BackupError, prepare_storage
from .binlog import (
    FIRST,
    MAGIC,
    QUERY,
    RECEIVER_STATE,
    ROTATE,
    STOP,
    BinlogError,
    Piece,
    Position,
    Series,
    all_series,
    archive_folder,
    piece_name,
    run_mark,
    series_name,
    split_header,
    whole_events,
)
from .binlog_sql import changes_rows
from .binlog_stream import ServerLog, created, look_at, open_stream, server_position
from .config import Config, ConfigError
from .crypto import SUFFIX, CryptoError, NoKey, is_sealed
from .durations import parse_duration
from .engine import engine_for
from .manifest import from_iso, fsync_path, is_good, iso, list_runs, utcnow
from .mysql import explain, mysql_errors
from .mysqltools import query, source_endpoint
from .receiver import MEASURE_EVERY, Receiver, receiver_lock
from .remote import BinlogStore, RemoteError
from .sealed import Sealer, seal_log_file, sealer_for
from .secrets import mask
from .tools import ToolError

log = logging.getLogger(__name__)

PIECE_SIZE = 16 * 1024 * 1024
# A commit gets its time a moment before it is in the log.
_COMMIT_DELAY = timedelta(seconds=1)
_NEXT_FILE_WITHIN = 60


class Writer:
    """Writes events into the pieces of one run."""

    def __init__(self, folder: Path, compress: int, sealer: Sealer | None = None) -> None:
        self.folder, self.compress, self.sealer = folder, compress, sealer
        self.file = ""
        self.start = self.offset = 0
        self.last_kind = 0
        self._facts: dict[str, int] = {}
        self._open: IO[bytes] | None = None
        self._written = 0

    @property
    def size(self) -> int:
        return self._written

    def go_on(self, at: Position, last_kind: int = 0) -> None:
        """Continue a file that ends there."""
        self.file, self.offset, self.last_kind = at.file, at.offset, last_kind

    def begin(self, file: str) -> None:
        """A new file. The one before is over, whether it says so or not."""
        self.pack()
        if self.last_kind not in (ROTATE, STOP):
            self._store(piece_name(self.file, self.offset), b"")
        self.go_on(Position.of(file, FIRST))

    def add(self, raw: bytes) -> None:
        if self._open is None:
            self.folder.mkdir(mode=0o700, exist_ok=True)
            self.start = self.offset
            path = self.folder / piece_name(self.file, self.start, "part")
            self._open = path.open("xb")
            self._written = 0
            self._facts = {"length": 0}
            if self.offset == FIRST:
                self._open.write(MAGIC)
                self._facts = {"length": len(MAGIC), "created": split_header(raw)[0]}
        self._open.write(raw)
        self._written += len(raw)
        self.offset += len(raw)
        self.last_kind = raw[4]
        self._facts["length"] += len(raw)
        self._facts.update(last=raw[4], last_at=split_header(raw)[0])

    def sync(self) -> None:
        if self._open:
            self._open.flush()
            os.fsync(self._open.fileno())

    def pack(self) -> None:
        """Finish the piece: from now on it does not change any more."""
        if self._open is None:
            return
        self._open.close()
        self._open = None
        part = self.folder / piece_name(self.file, self.start, "part")
        pack_part(part, self.compress, self.sealer, self._facts)
        self._written = 0

    def close(self) -> None:
        if self._open:
            self.sync()
            self._open.close()
            self._open = None

    def _store(self, name: str, content: bytes) -> None:
        temporary = self.folder / f".tmp-{name}"
        temporary.write_bytes(gzip.compress(content, self.compress, mtime=0))
        if self.sealer:
            target = self.folder / f"{name}{SUFFIX}"
            seal_log_file(self.sealer, temporary, target, length=len(content))
            temporary.unlink()
            return
        fsync_path(temporary)
        temporary.rename(self.folder / name)
        fsync_path(self.folder)


def pack_part(
    part: Path, compress: int, sealer: Sealer | None = None, known: dict[str, int] | None = None
) -> Path:
    """Finish a piece, encrypted when that is configured. `known` is what Piece.look() finds."""
    final = part.with_suffix(".gz")
    temporary = part.with_name(f".tmp-{final.name}")
    with part.open("rb") as plain, temporary.open("wb") as raw:
        with gzip.GzipFile("", "wb", compress, raw, mtime=0) as packed:
            while block := plain.read(1024 * 1024):
                packed.write(block)
    if sealer:
        final = final.with_name(f"{final.name}{SUFFIX}")
        seal_log_file(sealer, temporary, final, **(known or Piece.of(part).look()))
        temporary.unlink()
        part.unlink()
        return final
    fsync_path(temporary)
    temporary.rename(final)
    part.unlink()
    fsync_path(final.parent)
    return final


def tidy(folder: Path, compress: int, sealer: Sealer | None = None) -> None:
    """Finish what a process left that was killed. An event that was cut off is dropped."""
    for series in all_series(folder):
        for path in series.folder.glob(".tmp-*"):
            path.unlink()
        for path in series.folder.glob("*.part"):
            packed = path.with_suffix(".gz")
            if packed.exists() or packed.with_name(f"{packed.name}{SUFFIX}").exists():
                path.unlink()  # it had just been packed
        for piece in [p for p in series.pieces if not p.packed and p.path.exists()]:
            kept, _, last = whole_events(piece)
            if not last:
                piece.path.unlink()
                continue
            with piece.path.open("r+b") as fh:
                fh.truncate(kept)
            pack_part(piece.path, compress, sealer)


def _end_of(piece: Piece) -> dict[str, int]:
    """How a piece ends: its length, and the type and time of its last event."""
    if is_sealed(piece.path):
        return piece.facts
    found = {"length": piece.length}
    if raw := whole_events(piece)[2]:
        found |= {"last": raw[4], "last_at": split_header(raw)[0]}
    return found


class BinlogReceiver(Receiver):
    title = "binary log"
    state_name = RECEIVER_STATE

    def __init__(self, cfg: Config) -> None:
        if cfg.binlog is None:
            raise BinlogError("binlog is not configured")
        super().__init__(cfg)
        self.binlog = cfg.binlog
        self.source = source_endpoint(cfg.source)
        self.expected = (
            *(BinlogError, ToolError, BackupError, ConfigError),
            *(mysql_errors(), OSError),
        )
        self._pending: tuple[datetime, datetime, Position] | None = None
        self.sealer: Sealer | None = None

    def explain(self, exc: Exception) -> str:
        return explain(exc) if isinstance(exc, mysql_errors()) else str(exc)

    # -- one connection

    def _receive(self, stop: threading.Event) -> None:
        prepare_storage(self.cfg)
        engine_for(self.cfg.source.engine).version(self.source)
        self._pending = None
        with self.source.connect() as conn:
            seen = look_at(conn, self.cfg.source)
            if problem := seen.problem():
                raise BinlogError(problem)
            folder = archive_folder(self.storage, seen.server)
            folder.mkdir(mode=0o700, parents=True, exist_ok=True)
            self.sealer = sealer_for(self.cfg)
            with receiver_lock(folder) as name:
                tidy(folder, self.binlog.compress, self.sealer)
                self.state["server"] = seen.server
                writer = self._where(seen, folder)
                server_id = self.binlog.server_id or 2**31 | zlib.crc32(name.encode())
                with _Uploads(self, folder), _closing(writer):
                    self._follow(conn, seen, writer, server_id, stop)
        if not stop.is_set():
            raise BinlogError("the server ended the connection")

    def _where(self, seen: ServerLog, folder: Path) -> Writer:
        """Go on after the last event we have, if the server still can."""
        series = (all_series(folder) or [None])[-1]
        if series:
            place = self._after(seen, series)
            if isinstance(place, Position):
                writer = Writer(series.folder, self.binlog.compress, self.sealer)
                last = _end_of(series.last)
                over = not last["length"] or place.offset == FIRST
                writer.go_on(place, last_kind=ROTATE if over else last["last"])
                return writer
            log.error("binary log: cannot go on after the last piece, starting anew: %s", place)
            self._save(began_again_at=iso(utcnow()), began_again_because=place)
        file, began = self._first_file(seen)
        name = folder / series_name(began)
        if name.exists():
            raise BinlogError(f"{name} exists already, but is not a part of this log")
        writer = Writer(name, self.binlog.compress, self.sealer)
        writer.go_on(Position.of(file, FIRST))
        return writer

    def _after(self, seen: ServerLog, series: Series) -> Position | str:
        """The position to go on from, or why there is none."""
        last = series.last
        try:
            known = _end_of(last)
        except (NoKey, BinlogError) as exc:
            return str(exc)
        over = not known["length"] or known.get("last") in (ROTATE, STOP)
        end = Position(last.number, last.end, last.file)
        files = {Position.of(file, FIRST).number: file for file in seen.sizes}
        following = files.get(last.number + 1)
        if last.file in seen.sizes:
            if created(self.cfg.source, seen, last.file) != series.created(last.number):
                return f"the server has begun its log anew, and {last.file} is another file now"
            if seen.sizes[last.file] < end.offset:
                return f"the server has lost what followed {last.file}:{seen.sizes[last.file]}"
            if over and following:
                return Position(last.number + 1, FIRST, following)
            return end
        if following and known.get("last") == ROTATE:
            pause = created(self.cfg.source, seen, following) - known["last_at"]
            if 0 <= pause <= _NEXT_FILE_WITHIN:
                return Position(last.number + 1, FIRST, following)
        return f"the server has deleted {last.file}, which had not been received to its end"

    def _first_file(self, seen: ServerLog) -> tuple[str, int]:
        """The file that the newest backup needs, or else the one that is written now."""
        source = self.cfg.source
        for run in reversed(list_runs(self.storage, source_key=source.key)):
            mark = run_mark(run) if is_good(run) else None
            if mark and mark.server == seen.server and mark.position.file in seen.sizes:
                if created(source, seen, mark.position.file) == mark.created:
                    return mark.position.file, mark.created
                break
        file = list(seen.sizes)[-1]
        return file, created(source, seen, file)

    def _follow(
        self,
        conn: Any,
        seen: ServerLog,
        writer: Writer,
        server_id: int,
        stop: threading.Event,
    ) -> None:
        start = Position.of(writer.file, writer.offset)
        log.info("binary log: receiving into %s from %s on", writer.folder, start)
        every = parse_duration(self.binlog.offsite_every).total_seconds()
        next_measure = 0.0
        next_pack = time.monotonic() + every
        with open_stream(self.cfg.source, seen, start, server_id) as stream:
            for file, at, raw in stream:
                if file:
                    if file != writer.file:
                        writer.begin(file)
                    writer.add(raw)
                    if raw[4] == QUERY and changes_rows(raw):
                        self._statement(Position.of(file, at))
                now = time.monotonic()
                if writer.size >= PIECE_SIZE or raw[4:5] == bytes([ROTATE]):
                    writer.pack()
                if self.cfg.remote and writer.size and now >= next_pack:
                    writer.pack()
                    next_pack = now + every
                if now >= next_measure:
                    writer.sync()
                    self._measure(conn, stream.file, stream.offset)
                    next_measure = now + MEASURE_EVERY
                if stop.is_set():
                    return

    def _statement(self, at: Position) -> None:
        log.error("binary log: %s has a statement instead of rows", at)
        self._save(statement_at=str(at), statement_seen_at=iso(utcnow()))

    def _measure(self, conn: Any, file: str, offset: int) -> None:
        """Find out up to which moment everything has arrived.

        When we have passed the position that the server had at some earlier moment, then all
        transactions up to that moment are on our disk.
        """
        now = query(conn, "select utc_timestamp(6)")[0][0]
        position = server_position(conn)
        if position is None:
            return
        reached = Position.of(file, offset)
        here = (from_iso(f"{now.isoformat()}+00:00") - _COMMIT_DELAY, utcnow(), position)
        news: dict[str, object] = {"error": None, "position": str(reached)}
        if reached.number == position.number:
            news["behind_bytes"] = max(0, position.offset - reached.offset)
        if reached >= position:
            self._pending = here
        if self._pending and reached >= self._pending[2]:
            at, seen, _ = self._pending
            news |= {"covered_until": iso(at), "covered_seen_at": iso(seen)}
            self._pending = None
        self._pending = self._pending or here
        self._save(**news)


class _closing:  # noqa: N801
    def __init__(self, writer: Writer) -> None:
        self.writer = writer

    def __enter__(self) -> None:
        pass

    def __exit__(self, *exc: object) -> None:
        self.writer.close()


class _Uploads:
    """Copies finished pieces off-site, next to the receiving. A failure never stops that."""

    def __init__(self, receiver: BinlogReceiver, folder: Path) -> None:
        self.receiver, self.folder = receiver, folder
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def __enter__(self) -> None:
        if self.receiver.cfg.remote:
            self._thread = threading.Thread(target=self._work, name="binlog-offsite", daemon=True)
            self._thread.start()

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=20)

    def _work(self) -> None:
        store: BinlogStore | None = None
        while not self._stop.is_set():
            pause = 1.0
            try:
                store = store or BinlogStore(self.receiver.cfg, self.folder)
                if store.push_next():
                    self.receiver._save(offsite_at=iso(utcnow()), offsite_error=None)
                    pause = 0
                elif self.receiver.state.get("offsite_error"):
                    self.receiver._save(offsite_error=None)
            except (RemoteError, CryptoError, OSError) as exc:
                log.error("binary log off-site: %s", mask(str(exc)))
                self.receiver._save(offsite_error=mask(str(exc))[-300:])
                store, pause = None, 60.0
            except Exception as exc:
                log.exception("binary log off-site")
                self.receiver._save(offsite_error=mask(f"{type(exc).__name__}: {exc}")[-300:])
                store, pause = None, 60.0
            self._stop.wait(pause)
