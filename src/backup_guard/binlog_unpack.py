"""Binary logs with compression: binlog_transaction_compression and MariaDB's log_bin_compress."""

from __future__ import annotations

import io
import struct
import zlib
from collections.abc import Iterator
from typing import IO, Any

from .binlog import HEADER_SIZE, PACKED_ROWS, BinlogError, Event, read_event, split_header
from .tools import part_of


def inflate(packed: bytes) -> bytes:
    """What MariaDB compressed: one byte with the kind, the length, and zlib data."""
    if not packed or packed[0] & 0xE0 != 0x80 or not packed[0] & 7:
        raise BinlogError("this kind of compression is not known")
    skip = 1 + (packed[0] & 7)
    try:
        plain = zlib.decompress(packed[skip:])
    except zlib.error as exc:
        raise BinlogError(f"a compressed event is damaged: {exc}") from exc
    if len(plain) != int.from_bytes(packed[1:skip], "big"):
        raise BinlogError("a compressed event has the wrong length")
    return plain


def packed_number(raw: bytes, at: int) -> tuple[int, int]:
    """A number of 1 to 9 bytes, and where it ends."""
    first = raw[at]
    if first < 251:
        return first, at + 1
    length = {252: 2, 253: 3, 254: 8}.get(first)
    if length is None:
        raise BinlogError("this event cannot be read")
    return int.from_bytes(raw[at + 1 : at + 1 + length], "little"), at + 1 + length


def plain_rows(event: Event) -> Event:
    """The event with rows that MariaDB has compressed, as it would be without that."""
    kind = PACKED_ROWS[event.type]
    at = 8
    if kind >= 30:  # version 2 has room for more after the usual part
        at += struct.unpack_from("<H", event.body, at)[0]
    columns, at = packed_number(event.body, at)
    at += (columns + 7) // 8 * (2 if kind in (24, 31) else 1)
    body = event.body[:at] + inflate(event.body[at:])
    return Event(kind, event.timestamp, event.server_id, event.flags, 0, body, event.at)


def _zstd(raw: bytes) -> IO[bytes]:
    try:
        from compression import zstd

        return zstd.open(io.BytesIO(raw))
    except ImportError:
        pass
    try:
        import zstandard

        return io.BufferedReader(zstandard.ZstdDecompressor().stream_reader(io.BytesIO(raw)))
    except ImportError:
        raise BinlogError(
            "the server compresses its log (binlog_transaction_compression), and reading that "
            f"needs the zstandard package. {part_of('mysql')}"
        ) from None


def can_read_zstd() -> bool:
    try:
        _zstd(b"")
    except BinlogError:
        return False
    except Exception as exc:  # it is there, and does not like the empty input
        return bool(exc)
    return True


def payload_events(event: Event) -> Iterator[Event]:
    """The events of a transaction that MySQL wrote as one compressed event."""
    fields: dict[int, Any] = {}
    at = 0
    while True:
        key, at = packed_number(event.body, at)
        if key == 0:
            break
        length, at = packed_number(event.body, at)
        fields[key], _ = packed_number(event.body, at)
        at += length
    data = event.body[at : at + fields[1]]
    if fields.get(2) == 0:
        source = _zstd(data)
    elif fields.get(2) == 255:
        source = io.BytesIO(data)
    else:
        raise BinlogError(f"compression {fields.get(2)} at {event.at} is not known")
    try:
        while header := source.read(HEADER_SIZE):
            length = split_header(header)[3] if len(header) == HEADER_SIZE else 0
            raw = header + source.read(max(0, length - HEADER_SIZE))
            yield read_event(raw, False, event.at)
    except BinlogError:
        raise
    except Exception as exc:  # each library has its own
        raise BinlogError(f"the compressed transaction at {event.at} is damaged: {exc}") from exc
