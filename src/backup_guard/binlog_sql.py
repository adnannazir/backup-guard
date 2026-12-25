"""Statements in a binary log: what they do, and to which databases.

With binlog_format = ROW, changes of rows are in the log as rows. Statements are left for what
changes the structure: CREATE, ALTER, DROP and the like. To recover some databases and not others,
one has to know which ones such a statement touches. The databases are in the text only, and a
table without the name of a database belongs to the one that was in use.
"""

from __future__ import annotations

import re
import struct
import zlib
from collections.abc import Iterator
from dataclasses import dataclass, field

from .binlog import HEADER_SIZE, QUERY_PACKED, BinlogError, Event
from .binlog_unpack import inflate

_POST = struct.Struct("<IIBHH")

# Session settings that MySQL writes in front of a statement: number -> length of the value.
_FIXED = {0: 4, 1: 8, 3: 4, 4: 6, 7: 2, 8: 2, 9: 8, 10: 4, 13: 3, 14: 0, 15: 0, 16: 1, 17: 8}
_FIXED |= {18: 2, 19: 1, 20: 1}
_FIXED_MARIADB = {k: v for k, v in _FIXED.items() if k <= 10} | {128: 3, 129: 8}
_ANSI_QUOTES = 4
_NO_BACKSLASH = 1 << 20


@dataclass
class Query:
    """A statement with the settings of the session that ran it."""

    database: str
    sql: bytes
    error: int
    settings: dict[int, bytes] = field(default_factory=dict)
    updated: list[str] = field(default_factory=list)  # databases, as MySQL lists them

    def number(self, key: int) -> int | None:
        value = self.settings.get(key)
        return int.from_bytes(value, "little") if value is not None else None

    @property
    def text(self) -> str:
        return self.sql.decode(self.encoding, "surrogateescape")

    @property
    def encoding(self) -> str:
        from pymysql.charset import charset_by_id

        try:
            client = struct.unpack_from("<H", self.settings[4])[0]
            encoding = charset_by_id(client).encoding
            "".encode(encoding)
            return "utf-8" if encoding.startswith("utf") else encoding
        except (KeyError, LookupError, struct.error):  # collations that PyMySQL does not know
            return "utf-8"

    def statement(self) -> Statement:
        mode = self.number(1) or 0
        return describe(
            self.text, self.database, bool(mode & _ANSI_QUOTES), bool(mode & _NO_BACKSLASH)
        )


def parse_query(event: Event, mariadb: bool) -> Query:
    body = event.body
    _, _, name_length, error, length = _POST.unpack_from(body)
    start = _POST.size
    settings, updated = _settings(body[start : start + length], mariadb)
    start += length
    database = body[start : start + name_length].decode("utf-8", "surrogateescape")
    sql = body[start + name_length + 1 :]
    if event.type == QUERY_PACKED:
        sql = inflate(sql)
    return Query(database, sql, error, settings, updated)


def _settings(raw: bytes, mariadb: bool) -> tuple[dict[int, bytes], list[str]]:
    """The settings are in the order of their numbers, so what follows an unknown one is new."""
    found: dict[int, bytes] = {}
    updated: list[str] = []
    fixed = _FIXED_MARIADB if mariadb else _FIXED
    at = 0
    while at < len(raw):
        key = raw[at]
        at += 1
        if key in fixed:
            length = fixed[key]
            found[key] = raw[at : at + length]
            at += length
        elif key in (5, 6):  # time zone, catalog
            length = raw[at]
            found[key] = raw[at + 1 : at + 1 + length]
            at += 1 + length
        elif key == 2:  # catalog, of very old servers
            at += raw[at] + 2
        elif key == 11:  # user and host of the one who is meant by CURRENT_USER
            for part in range(2):
                length = raw[at]
                found[key + 100 * part] = raw[at + 1 : at + 1 + length]
                at += 1 + length
        elif key == 12 and not mariadb:
            count = raw[at]
            at += 1
            for _ in range(count if count != 254 else 0):
                end = raw.index(b"\0", at)
                updated.append(raw[at:end].decode("utf-8", "surrogateescape"))
                at = end + 1
        elif key == 131 and mariadb:  # character_set_collations: pairs of numbers
            length = 4 * raw[at]
            found[key] = raw[at + 1 : at + 1 + length]
            at += 1 + length
        else:
            break
    return found, updated


# ----------------------------------------------------------------------------- words

_WORDS = re.compile(
    r"""
    (?P<space>\s+|--[ \t\r\n][^\n]*|--$|\#[^\n]*)
    | /\*M?!(?:\d{5,6})?          # a comment that is no comment
    | \*/
    | (?P<comment>/\*.*?\*/)
    | (?P<name>`(?:[^`]|``)*`)
    | (?P<string>[xXbBnN]?'(?:[^'\\]|\\.|'')*')
    | (?P<double>"(?:[^"\\]|\\.|"")*")
    | (?P<word>[\w$\u0080-\uffff]+)
    | (?P<sign>.)
    """,
    re.X | re.S,
)
# The same for sessions in which a backslash is an ordinary character.
_WORDS_PLAIN = re.compile(
    _WORDS.pattern.replace(r"[^'\\]|\\.|''", "[^']|''").replace(r'[^"\\]|\\.|""', '[^"]|""'),
    re.X | re.S,
)


@dataclass(frozen=True)
class Word:
    kind: str  # name (in quotes), word, string or sign
    text: str
    start: int
    end: int

    def is_(self, *words: str) -> bool:
        return self.kind in ("word", "sign") and self.text.upper() in words


def split_words(sql: str, ansi_quotes: bool = False, no_backslash: bool = False) -> Iterator[Word]:
    for match in (_WORDS_PLAIN if no_backslash else _WORDS).finditer(sql):
        kind, text = match.lastgroup, match[0]
        if kind == "name":
            text = text[1:-1].replace("``", "`")
        elif kind == "double":
            kind = "name" if ansi_quotes else "string"
            text = text[1:-1].replace('""', '"') if ansi_quotes else text
        if kind in ("name", "word", "string", "sign"):
            yield Word(kind, text, *match.span())


# ----------------------------------------------------------------------------- statements

# What a statement is about, for the one who replays the log:
TRANSACTION = "transaction"  # BEGIN, COMMIT, SAVEPOINT, XA ...
DATABASE = "database"  # CREATE, ALTER or DROP DATABASE
OBJECT = "object"  # everything inside a database
ACCOUNT = "account"  # users, roles and rights
SERVER = "server"  # things outside of all databases, such as a tablespace
UPKEEP = "upkeep"  # changes no data: ANALYZE, OPTIMIZE, FLUSH ...
CHANGE = "change"  # changes rows, and should be in the log as rows
UNKNOWN = "unknown"

_CHANGES = {"INSERT", "UPDATE", "DELETE", "REPLACE", "LOAD", "CALL", "WITH", "DO", "SELECT"}
_CHANGES |= {"EXECUTE", "MERGE"}
_UPKEEP = {"ANALYZE", "OPTIMIZE", "REPAIR", "CHECK", "CHECKSUM", "FLUSH", "RESET", "KILL", "CACHE"}
_UPKEEP |= {"PURGE", "HELP", "USE"}
_KINDS = {
    "DATABASE": DATABASE,
    "SCHEMA": DATABASE,
    "USER": ACCOUNT,
    "ROLE": ACCOUNT,
    "SERVER": SERVER,
    "TABLESPACE": SERVER,
    "LOGFILE": SERVER,
    "REFERENCE": SERVER,  # SPATIAL REFERENCE SYSTEM
    "INSTANCE": SERVER,
    "RESOURCE": SERVER,
}
_OBJECTS = {"TABLE", "TABLES", "VIEW", "TRIGGER", "PROCEDURE", "FUNCTION", "EVENT", "INDEX"}
_OBJECTS |= {"SEQUENCE", "PACKAGE", "LIBRARY"}


@dataclass
class Statement:
    verb: str
    kind: str
    what: str = ""  # TABLE, VIEW ...
    databases: list[str] = field(default_factory=list)  # changed by it, each once
    reads: list[str] = field(default_factory=list)  # CREATE TABLE ... LIKE
    names: list[tuple[str, str]] = field(default_factory=list)  # (database, table) of a DROP
    temporary: bool = False
    keeps_open: bool = False  # CREATE TABLE ... START TRANSACTION: its rows follow
    imports: bool = False  # brings in a file that is not in the log
    path: bool = False  # names a file or folder on the server


def describe(
    sql: str, database: str, ansi_quotes: bool = False, no_backslash: bool = False
) -> Statement:
    words = list(split_words(sql, ansi_quotes, no_backslash))
    return _Reader(words, database).read()


class _Reader:
    def __init__(self, words: list[Word], database: str) -> None:
        self.words, self.database = words, database
        self.at = 0

    def _next(self) -> Word | None:
        return self.words[self.at] if self.at < len(self.words) else None

    def _take(self, *wanted: str) -> bool:
        word = self._next()
        if word and word.is_(*wanted):
            self.at += 1
            return True
        return False

    def _name(self) -> tuple[str, str] | None:
        """[database.]name"""
        first = self._next()
        if first is None or first.kind not in ("name", "word", "string"):
            return None
        self.at += 1
        if self._take("."):
            second = self._next()
            if second and second.kind in ("name", "word"):
                self.at += 1
                return first.text, second.text
        # `1.t` and the like: a digit after the dot makes no difference to the pattern above.
        return self.database, first.text

    def _exists(self) -> None:
        if self._take("IF"):
            self._take("NOT")
            self._take("EXISTS")

    def read(self) -> Statement:
        first = self._next()
        if first is None:
            return Statement("", UPKEEP)
        verb = first.text.upper() if first.kind in ("word", "sign") else ""
        self.at += 1
        if verb in ("BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "XA", "START"):
            return Statement(verb, TRANSACTION)
        if verb == "(" or verb in _CHANGES:
            return self._change(verb)
        if verb in ("GRANT", "REVOKE"):
            return Statement(verb, ACCOUNT)
        if verb == "SET":
            return Statement(verb, ACCOUNT)  # SET PASSWORD, SET DEFAULT ROLE
        if verb in _UPKEEP:
            return Statement(verb, UPKEEP)
        if verb in ("INSTALL", "UNINSTALL", "BINLOG", "CHANGE", "STOP"):
            return Statement(verb, SERVER)
        if verb == "TRUNCATE":
            self._take("TABLE")
            return self._object(verb, "TABLE", [self._name()])
        if verb == "RENAME":
            return self._rename()
        if verb in ("CREATE", "ALTER", "DROP"):
            return self._define(verb)
        return Statement(verb, UNKNOWN, databases=[self.database] * bool(self.database))

    def _object(self, verb: str, what: str, names: list[tuple[str, str] | None]) -> Statement:
        found = [name for name in names if name]
        if not found:
            raise BinlogError(f"cannot find out what this statement changes: {verb} {what}")
        databases = list(dict.fromkeys(database for database, _ in found))
        return Statement(verb, OBJECT, what, databases, names=found)

    def _change(self, verb: str) -> Statement:
        # What a server writes itself when it has lost the rows of a table in memory.
        if verb == "DELETE" and self._take("FROM"):
            name = self._name()
            if name and self._next() is None:
                return self._object("TRUNCATE", "TABLE", [name])
            return Statement(verb, CHANGE, databases=[name[0]] if name else [])
        if verb in ("INSERT", "REPLACE", "LOAD"):
            while (word := self._next()) and not word.is_("INTO"):
                self.at += 1
            self.at += 1
            self._take("TABLE")
        while self._take("LOW_PRIORITY", "IGNORE", "QUICK"):
            pass
        name = self._name() if verb in ("INSERT", "REPLACE", "LOAD", "UPDATE") else None
        return Statement(verb, CHANGE, databases=[name[0] if name else self.database])

    def _rename(self) -> Statement:
        if self._take("USER"):
            return Statement("RENAME", ACCOUNT)
        self._take("TABLE", "TABLES")
        names = []
        while True:
            self._exists()
            names.append(self._name())
            if not (self._take("TO") or self._take(",")):
                word = self._next()
                if word is None:
                    break
                self.at += 1  # WAIT n, NOWAIT
                if not self._next():
                    break
                continue
        return self._object("RENAME", "TABLE", names)

    def _define(self, verb: str) -> Statement:
        temporary = False
        while word := self._next():
            text = word.text.upper() if word.kind == "word" else ""
            self.at += 1
            if text == "DEFINER":
                self._definer()
            elif text == "TEMPORARY":
                temporary = True
            elif text in _KINDS:
                return self._whole(verb, _KINDS[text], text)
            elif text in _OBJECTS:
                statement = self._inside(verb, text)
                statement.temporary = temporary
                return statement
        return Statement(verb, UNKNOWN, databases=[self.database] * bool(self.database))

    def _definer(self) -> None:
        """DEFINER = user@host, where the user may be called TABLE."""
        self._take("=")
        self.at += 1
        if self._take("("):
            self._take(")")
        elif self._take("@"):
            self.at += 1

    def _whole(self, verb: str, kind: str, what: str) -> Statement:
        statement = Statement(verb, kind, what)
        if kind == DATABASE:
            self._exists()
            word = self._next()
            named = word and (
                word.kind == "name"
                or word.kind == "word"
                and not (verb == "ALTER" and self._is_option(word))
            )
            statement.databases = [word.text if named else self.database]
        statement.path = any(w.kind == "string" and "/" in w.text for w in self.words)
        return statement

    def _is_option(self, word: Word) -> bool:
        """ALTER DATABASE CHARACTER SET ... without a name means the one in use."""
        if not word.is_("CHARACTER", "CHARSET", "COLLATE", "DEFAULT", "READ", "COMMENT", "UPGRADE"):
            return word.is_("ENCRYPTION") and self.at + 1 < len(self.words)
        following = self.words[self.at + 1] if self.at + 1 < len(self.words) else None
        return following is not None

    def _inside(self, verb: str, what: str) -> Statement:
        if what == "PACKAGE":
            self._take("BODY")
        self._exists()
        if what == "INDEX":
            while (word := self._next()) and not word.is_("ON"):
                self.at += 1
            self.at += 1
        names = [self._name()]
        if verb == "DROP" and what in ("TABLE", "TABLES", "VIEW", "SEQUENCE"):
            while self._take(","):
                names.append(self._name())
        if what == "FUNCTION" and verb == "CREATE" and self._ahead("SONAME"):
            return Statement(verb, SERVER, "FUNCTION")
        statement = self._object(verb, what, names)
        if what == "TABLE" and verb == "CREATE":
            self._create_table(statement)
        elif what in ("TABLE", "EVENT") and verb == "ALTER":
            self._alter(statement)
        return statement

    def _ahead(self, word: str) -> bool:
        return any(w.is_(word) for w in self.words[self.at :])

    def _create_table(self, statement: Statement) -> None:
        self._take("(")
        if self._take("LIKE") and (name := self._name()):
            statement.reads = [name[0]]
        ending = [w.text.upper() for w in self.words[-2:]]
        statement.keeps_open = ending == ["START", "TRANSACTION"]
        for first, second in zip(self.words, self.words[1:], strict=False):
            if first.is_("DATA", "INDEX") and second.is_("DIRECTORY"):
                statement.path = True

    def _alter(self, statement: Statement) -> None:
        depth = 0
        while word := self._next():
            self.at += 1
            if word.kind == "sign":
                depth += {"(": 1, ")": -1}.get(word.text, 0)
            if depth or word.kind != "word":
                continue
            other = None
            if word.is_("RENAME") and not self._take("COLUMN", "INDEX", "KEY", "CONSTRAINT"):
                self._take("TO", "AS", "=")
                other = self._name()
            elif word.is_("EXCHANGE"):  # PARTITION p WITH TABLE t
                while (skipped := self._next()) and not skipped.is_("TABLE"):
                    self.at += 1
                self.at += 1
                other = self._name()
            elif word.is_("IMPORT", "DISCARD") and self._ahead("TABLESPACE"):
                statement.imports = word.is_("IMPORT")
            if other:
                statement.names.append(other)
                if other[0] not in statement.databases:
                    statement.databases.append(other[0])


# ----------------------------------------------------------------------------- a quick look


def changes_rows(raw: bytes) -> bool:
    """Whether a QUERY event changes rows with a statement, which cannot be replayed."""
    _, _, name_length, _, length = _POST.unpack_from(raw, HEADER_SIZE)
    sql = raw[HEADER_SIZE + _POST.size + length + name_length + 1 :]
    start = sql[:200].lstrip().upper()
    if not start.startswith((b"/", b"-", b"#", *(word.encode() for word in _CHANGES))):
        return False
    if zlib.crc32(raw[:-4]) == int.from_bytes(raw[-4:], "little"):  # it has a checksum
        sql = sql[:-4]
    return describe(sql[:4000].decode("latin-1"), "").kind == CHANGE
