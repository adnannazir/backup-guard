"""The text that mysqldump and mariadb-dump write: count what is in it, and adapt it.

Both programs write one statement after the other. Line breaks inside values are escaped, so a
line of data never holds half a string. That makes it cheap to count the rows while the dump
passes by, for every table and whatever its size, and the counts are true for exactly this dump.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field

from .binlog import Position

_NAME = rb"`((?:[^`]|``)+)`"
_CREATE_TABLE = re.compile(rb"CREATE TABLE " + _NAME)
_INSERT = re.compile(
    rb"INSERT INTO " + _NAME + rb" (?:\(`(?:[^`]|``)+`(?:, ?`(?:[^`]|``)+`)*\) )?VALUES"
)
_DEFINER = re.compile(rb"DEFINER=`(?:[^`]|``)*`(?:@`(?:[^`]|``)*`)?")
# How the lines start that name the owner of a view, trigger, event, function or procedure.
_HAS_DEFINER = (
    b"/*!50013 DEFINER=",
    b"/*!50003 CREATE*/ ",
    b"/*!50106 CREATE*/ ",
    b"CREATE DEFINER=",
)
# In front of each trigger, event, function and procedure.
_SETS_MODE = (b"/*!50003 SET sql_mode ",)
_EVENT = b"/*!50106 CREATE*/ "
_ENABLED = re.compile(rb" ENABLE DO ")
_VIEW = re.compile(rb"/\*!50001 VIEW " + _NAME)


_POSITION = re.compile(
    rb"-- CHANGE (?:MASTER|REPLICATION SOURCE) TO (?:MASTER|SOURCE)_LOG_FILE='([^']+)',"
    rb" (?:MASTER|SOURCE)_LOG_POS=(\d+)"
)


# What each part of a dump begins with.
_SECTIONS = (b"-- Table structure", b"-- Temporary ", b"-- Dumping ", b"-- Final ", b"CREATE ")


def position_line(position: Position) -> bytes:
    """What mysqldump writes itself with --source-data=2, for whoever recovers by hand."""
    return (
        "-- CHANGE REPLICATION SOURCE TO "
        f"SOURCE_LOG_FILE='{position.file}', SOURCE_LOG_POS={position.offset};\n"
    ).encode()


def unquote(name: bytes) -> str:
    return name.replace(b"``", b"`").decode()


def count_rows(values: bytes) -> int:
    """How many rows there are in (a piece of) a list such as (1,'x'),(2,'y')."""
    if b"'" in values:
        # Without escaped backslashes and quotes, every quote left starts or ends a string, so
        # each second piece between quotes is outside of them.
        values = values.replace(b"\\\\", b"").replace(b"\\'", b"")
        values = b"'".join(values.split(b"'")[::2])
    return values.count(b"),(") + values.lstrip().startswith(b"(")


@dataclass
class DumpScanner:
    """Reads a dump line by line. Afterwards, `rows` has every table in it."""

    rows: dict[str, int] = field(default_factory=dict)
    complete: bool = False
    reading: bool = False  # it has come to the first table, so its snapshot is open
    # Where the dump is in the binary log, when that is written in its first lines.
    position: tuple[str, int] | None = None
    _inserting: str | None = None
    _in_code: bool = False

    def feed(self, line: bytes) -> None:
        if not self.reading and line.startswith(_SECTIONS):
            self.reading = True
        if self._inserting is not None:  # MariaDB writes each row on a line of its own
            self._add(self._inserting, line)
        elif self._in_code:
            self._in_code = not line.startswith(b"DELIMITER ;\n")
        elif line.startswith(b"INSERT INTO"):
            match = _INSERT.match(line)
            if not match:
                raise ValueError(f"cannot read this line of the dump: {line[:80]!r}")
            self._add(unquote(match[1]), line[match.end() :])
        elif match := _CREATE_TABLE.match(line):
            self.rows.setdefault(unquote(match[1]), 0)
        elif line.startswith(b"DELIMITER ;;"):
            self._in_code = True
        elif line.startswith(b"-- Dump completed"):
            self.complete = self.reading = True
        elif not self.position and not self.rows and (match := _POSITION.match(line)):
            self.position = match[1].decode(), int(match[2])

    def _add(self, table: str, values: bytes) -> None:
        self.rows[table] = self.rows.get(table, 0) + count_rows(values)
        self._inserting = None if values.endswith(b";\n") else table


@dataclass
class Rewriter:
    """Changes a dump on its way into another database."""

    old_name: str
    new_name: str
    drop_definers: bool = False
    disable_events: bool = False
    forget_mode: bool = False
    disabled: int = 0
    # Where the final definition of each view is, to understand the client's error messages.
    views_at: dict[int, str] = field(default_factory=dict)

    def lines(self, dump: Iterable[bytes]) -> Iterator[bytes]:
        old, new = (
            b"`" + name.encode().replace(b"`", b"``") + b"`."
            for name in (self.old_name, self.new_name)
        )
        for number, line in enumerate(dump, 1):
            if line.startswith((b"INSERT", b"(")):
                yield line
                continue
            if self.forget_mode and line.startswith(_SETS_MODE):
                yield re.sub(rb",NO_AUTO_CREATE_USER|NO_AUTO_CREATE_USER,?", b"", line)
                continue
            if match := _VIEW.match(line):
                # The statement starts two lines earlier, which is what an error would name.
                self.views_at.update(
                    dict.fromkeys(range(number - 2, number + 1), unquote(match[1]))
                )
                # MariaDB writes the name of the database in front of every column.
                line = line.replace(old, new)
            elif line.startswith(_HAS_DEFINER):
                if self.drop_definers:
                    line = _DEFINER.sub(b"", line, count=1)
                if self.disable_events and line.startswith(_EVENT):
                    line, changed = _ENABLED.subn(b" DISABLE DO ", line, count=1)
                    self.disabled += changed
            yield line


_VIEW_SECTION = re.compile(rb"-- Final view structure for view " + _NAME)


def only_views(dump: Iterable[bytes], names: Iterable[str]) -> Iterator[bytes]:
    """The part of a dump that creates these views, which is at its end."""
    wanted = set(names)
    inside = False
    for line in dump:
        if line.startswith(b"-- "):
            match = _VIEW_SECTION.match(line)
            inside = bool(match and unquote(match[1]) in wanted)
        elif line.startswith(b"/*!40103 SET TIME_ZONE="):  # the end of the last one
            inside = False
        elif inside:
            yield line
