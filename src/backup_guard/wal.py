"""The WAL archive: every change that PostgreSQL writes down, kept between physical backups.

    <storage>/wal/<system identifier of the cluster>/
        000000010000000000000005.gz        a finished segment, read to its end when it arrived
        00000002.history.gz                where a new timeline began, after a failover or a restore
        incoming/                          the working folder of pg_receivewal
            000000010000000000000006.gz            the newest finished one: it goes on after this
            000000010000000000000007.gz.partial    what has been received of the current one

The files are what `pg_receivewal --compress` writes, so `gunzip` is all it takes to use them. When
local backups are encrypted, a segment is encrypted on its way out of incoming, and `.age` is added
to its name. The one or two newest ones, still in incoming, are readable. So are the history files,
which hold nothing but positions.
Nothing here needs a list of what should be there: segments are numbered, so a hole shows, and
gzip's own checksum and the header of the first page tell whether a file is what its name says.
"""

from __future__ import annotations

import gzip
import json
import logging
import os
import re
import struct
import time
import zlib
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from .config import Config
from .crypto import SUFFIX, NoKey, is_sealed, open_file, open_gzip
from .manifest import Run, from_iso, fsync_path, load_state
from .sealed import Sealer, changed_since, drop_facts, facts, seal_log_file

log = logging.getLogger(__name__)

WAL_DIR = "wal"
INCOMING = "incoming"
DAMAGED = ".damaged"
RECEIVER_STATE = "wal-receiver"
MOMENT_TEST = "restore-test.wal"

_SEGMENT = re.compile(r"([0-9A-F]{8})([0-9A-F]{8})([0-9A-F]{8})\.gz(\.partial)?(?:\.age)?")
_HISTORY = re.compile(r"([0-9A-F]{8})\.history(?:\.gz)?")
_SYSTEM_ID = re.compile(r"\d{1,20}")
# The first page of a segment: magic, flags, timeline, address, rest of a record, system
# identifier, size of a segment, size of a page.
_HEADER = struct.Struct("=HHIQI4xQII")
_CHUNK = 1024 * 1024


class WalError(Exception):
    """WAL is missing, damaged, or cannot be received."""


def is_wal_file(name: str) -> bool:
    return bool(_SEGMENT.fullmatch(name) or _HISTORY.fullmatch(name))


def parse_lsn(text: str) -> int:
    match = re.fullmatch(r"([0-9A-Fa-f]{1,8})/([0-9A-Fa-f]{1,8})", text.strip())
    if not match:
        raise ValueError(f"not a WAL position: {text!r} (it looks like 1/6F2A0C8)")
    return int(match[1], 16) << 32 | int(match[2], 16)


def format_lsn(lsn: int) -> str:
    return f"{lsn >> 32:X}/{lsn & 0xFFFFFFFF:X}"


def segment_name(timeline: int, number: int, size: int) -> str:
    per_id = 2**32 // size
    return f"{timeline:08X}{number // per_id:08X}{number % per_id:08X}"


# ----------------------------------------------------------------------------- single files


def _header(first: bytes) -> dict[str, int] | None:
    if len(first) < _HEADER.size:
        return None
    _, flags, timeline, address, _, system_id, size, _ = _HEADER.unpack_from(first)
    if not flags & 2 or size < 2**20 or size > 2**30 or size & (size - 1):
        return None
    return {"timeline": timeline, "address": address, "system_id": system_id, "size": size}


def _unpacked(path: Path) -> Iterator[bytes]:
    """What is in a gzip file, as far as it was written. A cut-off end is no error here."""
    unpacker = zlib.decompressobj(31)
    with open_file(path) as fh:
        while block := fh.read(_CHUNK):
            try:
                if data := unpacker.decompress(block):
                    yield data
            except zlib.error:
                return


def read_partial(path: Path) -> bytes:
    """The beginning of a segment that is still being received."""
    return b"".join(_unpacked(path))


def check_segment(path: Path, system_id: str) -> int:
    """Read a finished segment to its end. Returns the segment size.

    Raises WalError when the content is wrong, and OSError when it cannot be read: that may be
    a disk that is briefly away, and must not count as damage.
    """
    match = _SEGMENT.fullmatch(path.name)
    if not match:
        raise WalError(f"{path.name}: not a WAL file")
    length, first = 0, b""
    try:
        with open_gzip(path) as fh:
            while block := fh.read(_CHUNK):
                first = first or block[: _HEADER.size]
                length += len(block)
    except (EOFError, zlib.error, gzip.BadGzipFile) as exc:
        raise WalError(f"{path.name}: damaged: {exc}") from exc
    header = _header(first)
    if header is None:
        raise WalError(f"{path.name}: does not start like a WAL file")
    size = header["size"]
    if length != size:
        raise WalError(f"{path.name}: holds {length} bytes instead of {size}")
    number = int(match[2], 16) * (2**32 // size) + int(match[3], 16)
    if header["address"] != number * size:
        raise WalError(f"{path.name}: holds another part of the WAL")
    if str(header["system_id"]) != system_id:
        raise WalError(f"{path.name}: comes from another cluster")
    return size


def unpack_segment(path: Path, target: Path) -> None:
    try:
        with open_gzip(path) as packed, target.open("wb") as out:
            while block := packed.read(_CHUNK):
                out.write(block)
    except (EOFError, zlib.error, gzip.BadGzipFile) as exc:
        raise WalError(f"{path.name}: damaged: {exc}") from exc


# ----------------------------------------------------------------------------- the archive


@dataclass
class Chain:
    """The WAL that follows a backup, up to the first hole."""

    timeline: int
    first: int
    size: int
    files: list[tuple[str, Path]] = field(default_factory=list)  # finished segments in order
    partial: tuple[str, Path] | None = None  # the one after them, while it is received
    missing: str | None = None  # the first hole, when there is WAL after it

    @property
    def last_name(self) -> str | None:
        return self.partial[0] if self.partial else self.files[-1][0] if self.files else None

    def __len__(self) -> int:
        return len(self.files) + bool(self.partial)


class Archive:
    """The WAL of one cluster in a folder. What it knows is from the moment it was created."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self.system_id = folder.name
        self.files: dict[tuple[int, int, int], Path] = {}
        self.partials: dict[tuple[int, int, int], Path] = {}
        self._history_files: dict[int, Path] = {}
        # A segment moves from incoming to the archive, so look there first and here second.
        for place in (folder / INCOMING, folder):
            if not place.is_dir():
                continue
            for name in os.listdir(place):
                path = place / name
                if match := _SEGMENT.fullmatch(name):
                    key = (int(match[1], 16), int(match[2], 16), int(match[3], 16))
                    (self.partials if match[4] else self.files)[key] = path
                elif match := _HISTORY.fullmatch(name):
                    self._history_files[int(match[1], 16)] = path
        self._size: int | None = None

    def __bool__(self) -> bool:
        return bool(self.files or self.partials)

    @property
    def size(self) -> int:
        """Bytes in a segment. It is fixed when a cluster is created; 16 MB unless changed."""
        if self._size is None:
            for path in (*sorted(self.files.values()), *self.partials.values()):
                if known := is_sealed(path) and facts(path).get("length"):
                    self._size = int(known)
                    return self._size
                try:
                    header = _header(next(_unpacked(path), b""))
                except (OSError, EOFError, NoKey):
                    continue
                if header:
                    self._size = header["size"]
                    return self._size
            return 16 * 1024 * 1024
        return self._size

    @property
    def bytes_on_disk(self) -> int:
        total = 0
        for path in (*self.files.values(), *self.partials.values()):
            try:
                total += path.stat().st_size
            except OSError:  # it has just been moved
                continue
        return total

    def number(self, key: tuple[int, int, int]) -> int:
        return key[1] * (2**32 // self.size) + key[2]

    def _key(self, timeline: int, number: int) -> tuple[int, int, int]:
        per_id = 2**32 // self.size
        return timeline, number // per_id, number % per_id

    def history(self, timeline: int) -> list[tuple[int, int]]:
        """[(older timeline, where it was left)], oldest first."""
        path = self._history_files.get(timeline)
        if path is None:
            return []
        raw = path.read_bytes()
        try:
            text = (gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw).decode()
            lines = [ln.split("\t") for ln in text.splitlines() if ln and not ln.startswith("#")]
            return [(int(parts[0]), parse_lsn(parts[1])) for parts in lines]
        except (ValueError, IndexError, EOFError, zlib.error) as exc:
            raise WalError(f"{path.name}: cannot be read: {exc}") from exc

    def history_files(self) -> dict[str, Path]:
        return {f"{tli:08X}.history": path for tli, path in sorted(self._history_files.items())}

    def newest_timeline(self, timeline: int, after: int) -> int:
        """The newest timeline that grew out of this one after the given position."""
        children = [
            tli
            for tli in self._history_files
            if any(old == timeline and left >= after for old, left in self.history(tli))
        ]
        return max([timeline, *children])

    def chain(self, timeline: int, end_lsn: int, follow: int | None = None) -> Chain:
        """The WAL after a backup that ended at `end_lsn` on `timeline`.

        `follow` chooses the timeline to end on; the default is the newest one that fits.
        """
        target = follow or self.newest_timeline(timeline, end_lsn)
        steps = [*self.history(target), (target, None)]
        if timeline not in [tli for tli, _ in steps]:
            raise WalError(f"timeline {target} does not come from the backup's timeline {timeline}")
        for old, left in steps:
            if old == timeline and left is not None and left < end_lsn:
                raise WalError(f"timeline {target} began before the end of this backup")

        def timeline_at(number: int) -> int:
            # The segment in which a new timeline begins is written again by the new one.
            for old, left in steps:
                if left is None or number < left // self.size:
                    return old
            return target

        first = end_lsn // self.size
        chain = Chain(target, first, self.size)
        number = first
        while path := self.files.get(self._key(timeline_at(number), number)):
            chain.files.append((segment_name(timeline_at(number), number, self.size), path))
            number += 1
        key = self._key(timeline_at(number), number)
        name = segment_name(key[0], number, self.size)
        if key in self.partials:
            chain.partial = (name, self.partials[key])
            number += 1  # anything after it means that the rest of it is missing
        on_path = {tli for tli, _ in steps}
        if any(
            self.number(k) >= number and k[0] == timeline_at(self.number(k))
            for k in (*self.files, *self.partials)
            if k[0] in on_path
        ):
            chain.missing = name
        return chain


def archive_folder(storage: Path, system_id: str) -> Path:
    return storage / WAL_DIR / system_id


def archives(storage: Path) -> list[Path]:
    root = storage / WAL_DIR
    if not root.is_dir():
        return []
    return sorted(p for p in root.iterdir() if p.is_dir() and _SYSTEM_ID.fullmatch(p.name))


def receiver_state(storage: Path, source_key: str) -> dict[str, Any] | None:
    return load_state(storage, source_key, RECEIVER_STATE)


def covered_until(cfg: Config) -> datetime | None:
    """The moment on the server up to which everything has arrived."""
    state = receiver_state(cfg.backup.storage, cfg.source.key) or {}
    return from_iso(state.get("covered_until"))


# ----------------------------------------------------------------------------- new arrivals


def _keep(path: Path, sealer: Sealer | None, length: int | None = None) -> Path:
    """Move a file from incoming to the archive, encrypted when that is configured."""
    folder = path.parent.parent
    if sealer is None:
        return path.rename(folder / path.name)
    target = folder / f"{path.name}{SUFFIX}"
    seal_log_file(sealer, path, target, **({"length": length} if length else {}))
    path.unlink()
    return target


def seal(folder: Path, sealer: Sealer | None = None) -> tuple[list[Path], list[str]]:
    """Check finished segments and move them into the archive.

    The newest one stays, because pg_receivewal looks at it to know where to go on.
    Returns (what is now in the archive, problems).
    """
    incoming = folder / INCOMING
    done: list[Path] = []
    problems: list[str] = []
    names = sorted(os.listdir(incoming)) if incoming.is_dir() else []
    finished = [n for n in names if (m := _SEGMENT.fullmatch(n)) and not m[4]]
    newest = max((n for n in names if _SEGMENT.fullmatch(n)), default="")
    for name in finished[:-1]:
        path = incoming / name
        try:
            size = check_segment(path, folder.name)
        except WalError as exc:
            log.error("WAL: %s", exc)
            problems.append(str(exc))
            path.rename(folder / f"{name}{DAMAGED}")
            continue
        done.append(_keep(path, sealer, size))
    for name in names:
        if name.endswith(".gz.partial") and name != newest and _SEGMENT.fullmatch(name):
            # The rest of a timeline that was left. Nothing will be added to it.
            _keep(incoming / name, sealer)
        elif _HISTORY.fullmatch(name) and not (folder / name).exists():
            temporary = folder / f".tmp-{name}"
            temporary.write_bytes((incoming / name).read_bytes())
            temporary.rename(folder / name)
            done.append(folder / name)
    if done or problems:
        fsync_path(folder)
    return done, problems


def set_aside(folder: Path, sealer: Sealer | None = None) -> None:
    """Empty the working folder into the archive, before receiving starts at a new place."""
    seal(folder, sealer)
    incoming = folder / INCOMING
    for path in sorted(incoming.iterdir()) if incoming.is_dir() else []:
        if _SEGMENT.fullmatch(path.name):
            _keep(path, sealer)
        elif _HISTORY.fullmatch(path.name):
            path.unlink()  # there is a copy in the archive
    fsync_path(folder)


def _plain_segments(folder: Path) -> list[tuple[Path, re.Match]]:
    found = [(path, _SEGMENT.fullmatch(path.name)) for path in sorted(folder.glob("*.gz*"))]
    return [(path, match) for path, match in found if match and not is_sealed(path)]


def unsealed(folder: Path) -> int:
    return len(_plain_segments(folder))


def seal_archive(folder: Path, sealer: Sealer) -> int:
    """Encrypt what was received before encryption was turned on. Returns the number of files."""
    count = 0
    for path, match in _plain_segments(folder):
        length = {} if match[4] else {"length": check_segment(path, folder.name)}
        target = seal_log_file(sealer, path, path.with_name(f"{path.name}{SUFFIX}"), **length)
        if sealer.readable and length:
            check_segment(target, folder.name)
        path.unlink()
        count += 1
    return count


def _check(path: Path, system_id: str) -> None:
    """Without the secret key, only the checksum of an encrypted segment can be compared."""
    try:
        check_segment(path, system_id)
    except NoKey:
        if changed_since(path):
            raise WalError(f"{path.name}: checksum does not match") from None


def check_archive(folder: Path) -> list[str]:
    """Read every segment again. A damaged one is renamed, so that it counts as missing."""
    problems = []
    for path in sorted(folder.glob("*.gz*")):
        match = _SEGMENT.fullmatch(path.name)
        if not match or match[4]:
            continue
        try:
            _check(path, folder.name)
        except WalError as exc:
            log.error("WAL: %s", exc)
            problems.append(str(exc))
            path.rename(path.with_name(path.name + DAMAGED))
        except FileNotFoundError:
            continue
        except OSError as exc:
            problems.append(f"{path.name}: cannot be read: {exc.strerror}")
    return problems


# ----------------------------------------------------------------------------- backups and WAL


@dataclass(frozen=True)
class BackupEnd:
    """What a physical backup needs from the archive to go beyond its own end."""

    system_id: str
    timeline: int
    start_lsn: int
    end_lsn: int


def read_wal_range(path: Path, system_id: str | None) -> dict[str, Any] | None:
    """Where the backup begins and ends in the WAL. The archive must go on from its end."""
    try:
        data = json.loads(path.read_bytes())
        ranges = sorted(data["WAL-Ranges"], key=lambda r: int(r["Timeline"]))
        return {
            "system_identifier": str(data.get("System-Identifier") or system_id or ""),
            "timeline": int(ranges[-1]["Timeline"]),
            "start_lsn": str(ranges[0]["Start-LSN"]),
            "end_lsn": str(ranges[-1]["End-LSN"]),
        }
    except (OSError, ValueError, KeyError, TypeError, IndexError):
        return None


def backup_end(run: Run) -> BackupEnd | None:
    """None when the run does not say it, so callers have to assume the worst."""
    info = run.data.get("wal")
    if not info and run.type == "physical":  # made before 0.5
        info = read_wal_range(run.path / "backup_manifest", run.data.get("system_identifier"))
    try:
        end = BackupEnd(
            str(info["system_identifier"]),
            int(info["timeline"]),
            parse_lsn(info["start_lsn"]),
            parse_lsn(info["end_lsn"]),
        )
    except (KeyError, TypeError, ValueError):
        return None
    return end if end.system_id else None


def settled_chain(run: Run, folder: Path) -> tuple[Archive, Chain]:
    """The chain for a look from outside, while the receiver moves files about."""
    for attempt in range(3):
        archive = Archive(folder)
        chain = chain_after(run, archive)
        if not chain.missing:
            break
        if attempt < 2:  # perhaps a file was renamed while the folder was read
            time.sleep(0.2)
    return archive, chain


def chain_after(run: Run, archive: Archive, follow: int | None = None) -> Chain:
    end = backup_end(run)
    if end is None:
        raise WalError(f"backup {run.run_id} does not say where it ends in the WAL")
    if end.system_id != archive.system_id:
        raise WalError(f"backup {run.run_id} comes from another cluster than this WAL")
    return archive.chain(end.timeline, end.end_lsn, follow)


# ----------------------------------------------------------------------------- clean-up


def unneeded(archive: Archive, runs: list[Run]) -> tuple[list[Path], str | None]:
    """WAL files that no kept backup needs, and why nothing may be deleted, if so.

    `runs` are all backups that are still there, of every server that shares the storage. WAL
    from the start of the oldest one stays, whatever state that backup is in: a damaged backup may
    be the only one that reaches back that far.
    """
    needed = []
    for run in runs:
        if run.status == "unreadable":
            return [], f"the manifest of {run.run_id} cannot be read; no WAL deleted"
        if run.type != "physical":
            continue
        end = backup_end(run)
        if end is None:
            if run.status == "failed":  # nothing in it to go on from
                continue
            return [], f"backup {run.run_id} does not say which WAL it needs; none deleted"
        if end.system_id == archive.system_id:
            needed.append(end.start_lsn // archive.size)
    if not needed:
        return [], "no physical backup of this cluster yet; no WAL deleted"
    floor = min(needed)
    old = [
        path
        for found in (archive.files, archive.partials)
        for key, path in sorted(found.items())
        # What pg_receivewal works with is not ours to touch.
        if archive.number(key) < floor and path.parent == archive.folder
    ]
    return old, None


def prune_archive(
    folder: Path, runs: list[Run], dry_run: bool = False
) -> tuple[int, str | None, list[str]]:
    """Returns (number of files deleted, reason for deleting nothing, errors)."""
    old, reason = unneeded(Archive(folder), runs)
    errors, count = [], 0
    for path in old:
        try:
            if not dry_run:
                path.unlink()
            count += 1
        except OSError as exc:
            errors.append(f"cannot delete {path.name}: {exc.strerror}")
    if not dry_run:
        drop_facts(folder, [path.name for path in old if not path.exists()])
    if count:
        log.info("%s %d WAL file(s)", "would delete" if dry_run else "deleted", count)
    return count, reason, errors
