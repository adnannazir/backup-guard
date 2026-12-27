"""The binary log without a server: made-up events in made-up archives."""

from __future__ import annotations

import gzip
import struct
import zlib
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from backup_guard import binlog
from backup_guard.binlog import (
    FORMAT,
    GTID,
    QUERY,
    ROTATE,
    STOP,
    TABLE_MAP,
    XID,
    BinlogError,
    Event,
    Mark,
    Position,
    Series,
)
from backup_guard.binlog_receiver import Writer, tidy
from backup_guard.binlog_replay import (
    Assembler,
    Goal,
    Replayer,
    Selection,
    Sink,
    _xa_key,
    committed_at,
)
from backup_guard.binlog_sql import (
    ACCOUNT,
    CHANGE,
    DATABASE,
    OBJECT,
    SERVER,
    TRANSACTION,
    UPKEEP,
    changes_rows,
    describe,
)
from backup_guard.binlog_unpack import inflate
from backup_guard.config import Config
from backup_guard.manifest import Run, iso, save_state, utcnow
from backup_guard.metrics import render_metrics
from backup_guard.mysql_recovery import choose_run, make_plan
from backup_guard.retention import delete_run
from backup_guard.status import check_health

from .conftest import make_run

T0 = int(datetime(2026, 12, 25, 14, tzinfo=timezone.utc).timestamp())
WRITE_ROWS = 30


class Log:
    """Writes events like a server would, through the receiver's Writer."""

    def __init__(
        self, folder: Path, file: str = "binlog.000001", began: int = T0, version: str = "8.4.0"
    ) -> None:
        self.version = version
        self.checksum = not version.startswith("5.5")
        self.writer = Writer(folder / binlog.series_name(began), 1)
        self.now = began
        self.open(file)

    def open(self, file: str) -> None:
        if self.writer.file:
            self.writer.begin(file)
        else:
            self.writer.go_on(Position.of(file, 4))
        version = self.version.encode().ljust(50, b"\0")
        body = struct.pack("<H", 4) + version + bytes(4) + b"\x13" + bytes(30)
        self.add(FORMAT, body + b"\x01" * self.checksum)

    def add(self, kind: int, body: bytes, flags: int = 0) -> Position:
        event = Event(kind, self.now, 1, flags, 0, body)
        event.end = self.writer.offset + len(event.packed(self.checksum))
        self.writer.add(event.packed(self.checksum))
        return self.here

    @property
    def here(self) -> Position:
        return Position.of(self.writer.file, self.writer.offset)

    def begin(self, micros: int = 0) -> None:
        when = (self.now * 1_000_000 + micros) | 1 << 55
        body = bytes(25) + b"\x02" + bytes(16) + when.to_bytes(7, "little") + bytes(7)
        self.add(GTID, body)

    def query(self, sql: str, database: str = "", error: int = 0) -> None:
        name = database.encode()
        body = struct.pack("<IIBHH", 1, 0, len(name), error, 0) + name + b"\0" + sql.encode()
        self.add(QUERY, body)

    def ddl(self, sql: str, database: str = "shop") -> None:
        self.begin()
        self.query(sql, database)
        self.now += 1

    def rows(self, database: str, table: int, text: bytes = b"row", ends: bool = True) -> None:
        name = database.encode()
        head = table.to_bytes(6, "little")
        self.add(TABLE_MAP, head + b"\1\0" + bytes([len(name)]) + name + b"\0\1t\0\1\3\0\0")
        self.add(WRITE_ROWS, head + struct.pack("<H", ends) + b"\2\0\1\xff" + text)

    def commit(self) -> Position:
        end = self.add(XID, bytes(8))
        self.now += 1
        return end

    def transaction(self, *databases: str) -> Position:
        self.begin()
        self.query("BEGIN")
        for number, name in enumerate(databases):
            self.rows(name, number + 10)
        return self.commit()

    def rotate(self, following: str) -> None:
        self.add(ROTATE, struct.pack("<Q", 4) + following.encode())
        self.open(following)

    def close(self) -> Series:
        self.writer.close()
        return Series(self.writer.folder)


class Notes(Sink):
    """Writes down what it is given."""

    def __init__(self) -> None:
        super().__init__()
        self.seen: list[str] = []

    def rows(self, rows) -> None:
        self.seen.append(f"rows {len([e for e in rows.events if e[4] == WRITE_ROWS])}")

    def commit(self) -> None:
        self.seen.append("commit")

    def rollback(self) -> None:
        self.seen.append("rollback")

    def run(self, query, event, statement) -> None:
        self.seen.append(query.text)

    def plain(self, text: bytes) -> None:
        self.seen.append(text.decode())


@pytest.fixture
def folder(tmp_path):
    path = tmp_path / "binlog" / "0123456789abcdef0123456789abcdef"
    path.mkdir(parents=True)
    return path


def replay(series, starts, goal=None, sink=None, **options):
    start = min(starts.values())
    selection = Selection(starts, **options)
    return Replayer(series, selection, sink or Sink(), False).run(start, goal or Goal())


# ----------------------------------------------------------------------------- the archive


def test_pieces_make_the_file_again(folder):
    log = Log(folder)
    expected = b"\xfebin"
    for number in range(5):
        log.transaction("shop")
        if number % 2:
            log.writer.pack()
    log.rotate("binlog.000002")
    log.transaction("shop")
    series = log.close()
    assert [p.packed for p in series.pieces][-1] is False
    first = b"".join(p.open().read() for p in series.files[1])
    assert first.startswith(expected)
    assert len(first) == series.files[1][-1].end
    events = list(series.events(Position.of("binlog.000001", 4)))
    assert [e.type for e in events].count(XID) == 6
    assert [e.type for e in events].count(FORMAT) == 2
    assert series.hole() is None
    assert binlog.check_archive(folder) == []
    # From the middle, only the description of the format comes first.
    late = events[-3].at
    assert [e.type for e in series.events(late)][0] == FORMAT
    assert [e.at for e in series.events(late)][1:] == [e.at for e in events[-3:]]


def test_a_file_without_an_end(folder):
    """The server crashed. The next file still follows, because the receiver says so."""
    log = Log(folder)
    log.transaction("shop")
    log.open("binlog.000002")
    log.transaction("shop")
    series = log.close()
    assert series.files[1][-1].length == 0
    assert [e.type for e in series.events(Position.of("binlog.000001", 4))].count(XID) == 2
    series.files[1][-1].path.unlink()
    with pytest.raises(BinlogError, match="and later are missing"):
        list(Series(series.folder).events(Position.of("binlog.000001", 4)))


def test_holes_and_damage(folder):
    log = Log(folder)
    for number in range(2, 6):
        log.transaction("shop")
        log.writer.pack()
        log.transaction("shop")
        log.rotate(f"binlog.{number:06d}")
    series = log.close()
    assert series.hole() is None
    piece = series.files[3][0].path
    raw = bytearray(gzip.decompress(piece.read_bytes()))
    raw[-6] ^= 1
    piece.write_bytes(gzip.compress(raw))
    assert "does not match its checksum" in binlog.check_archive(folder)[0]
    series = Series(series.folder)
    assert series.hole() == "binlog.000003:4"
    assert series.hole(Position.of("binlog.000004", 4)) is None
    with pytest.raises(BinlogError, match="is missing"):
        list(series.events(Position.of("binlog.000001", 4)))
    for piece in series.files[2]:
        piece.path.unlink()
    assert Series(series.folder).hole() == "binlog.000002:4"


def test_what_a_killed_receiver_left(folder):
    log = Log(folder)
    log.transaction("shop")
    end = log.here
    log.transaction("shop")
    series = log.close()
    part = series.last.path
    with part.open("r+b") as fh:
        fh.truncate(end.offset + 30)
    (part.parent / ".tmp-binlog.000001.000000000004.gz").write_bytes(b"half")
    assert Series(series.folder).last.path == part
    tidy(folder, 1)
    series = Series(series.folder)
    assert [p.name for p in series.folder.iterdir()] == ["binlog.000001.000000000004.gz"]
    assert series.last.end == end.offset
    assert binlog.check_archive(folder) == []


def run_at(when: int, position: Position, server: str, created: int = T0, **data) -> Run:
    mark = Mark(server, created, position).dump()
    at = datetime.fromtimestamp(when, timezone.utc).isoformat()
    dump = {"kind": "dump", "database": "shop", "name": "x", "binlog": {**mark, "at": at}}
    info = {"run_id": f"r{when}", "status": "ok", "type": "logical", "binlog": mark}
    return Run(Path("/nowhere"), {**info, "files": [dump], **data})


def test_clean_up_keeps_what_a_backup_needs(folder):
    log = Log(folder)
    marks = []
    for number in range(2, 6):
        log.transaction("shop")
        marks.append((log.here, log.writer.offset))
        log.rotate(f"binlog.{number:06d}")
    log.close()
    server = folder.name

    def created(number: int) -> int:
        return binlog.all_series(folder)[0].created(number)

    runs = [
        run_at(T0 + 90, marks[2][0], server, created(3)),
        run_at(T0 + 99, log.here, server, created(5)),
    ]
    unreadable = Run(Path("/nowhere"), {"run_id": "bad", "status": "unreadable"})
    assert binlog.prune_archive(folder, [*runs, unreadable])[:2] == (
        0,
        "the manifest of nowhere cannot be read; no binary log deleted",
    )
    assert binlog.prune_archive(folder, [])[0] == 0
    assert binlog.prune_archive(folder, runs, dry_run=True)[0] == 2
    assert binlog.prune_archive(folder, runs)[0] == 2
    assert min(binlog.all_series(folder)[0].files) == 3
    # A backup of another server says nothing about this one.
    other = run_at(T0 + 99, marks[3][0], "f" * 32, created(4))
    assert binlog.prune_archive(folder, [other])[0] == 0


def test_the_same_name_in_two_runs(folder):
    """After RESET MASTER, the numbers begin again."""
    old = Log(folder)
    old.transaction("shop")
    old.close()
    new = Log(folder, began=T0 + 1000)
    new.transaction("shop")
    new.close()
    at = Position.of("binlog.000001", 200)
    assert binlog.find_series(folder, Mark("s", T0, at)).name == binlog.series_name(T0)
    assert binlog.find_series(folder, Mark("s", T0 + 1000, at)).name == binlog.series_name(
        T0 + 1000
    )
    assert binlog.find_series(folder, Mark("s", T0 + 5, at)) is None


@pytest.mark.parametrize(
    ("name", "good"),
    [
        ("20261225T140500Z/binlog.000012.000000000004.gz", True),
        ("20261225T140500Z/my log.000012.000000000004.gz", True),
        ("20261225T140500Z/binlog.000012.000000000004.part", False),
        ("../../etc/binlog.000012.000000000004.gz", False),
        ("20261225T140500Z/../binlog.000012.000000000004.gz", False),
        ("binlog.000012.000000000004.gz", False),
    ],
)
def test_names_of_pieces(name, good):
    assert binlog.is_piece(name) is good


# ----------------------------------------------------------------------------- the replay


def test_each_database_has_its_own_beginning(folder):
    log = Log(folder)
    first = log.here
    log.transaction("shop", "crm", "other")
    middle = log.here
    log.transaction("shop", "crm")
    log.transaction("other")
    series = log.close()
    notes = Notes()
    found = replay(series, {"shop": first, "crm": middle}, sink=notes)
    assert found.transactions == 2
    # One transaction with one row for shop, and one with a row for both, sent together.
    assert notes.seen == ["rows 3", "commit", "commit"]


@pytest.mark.parametrize("version", ["5.7.44-log", "5.6.51", "5.5.62-log"])
def test_goals_in_an_old_log(folder, version):
    """Before 8.0, only the end of a transaction says when it was committed."""
    log = Log(folder, version=version)
    announced = version.startswith("5.7")

    def begin():
        if announced:
            log.add(GTID, bytes(25) + b"\x02" + bytes(16))

    start = log.here
    begin()
    log.query("BEGIN")
    log.rows("shop", 5)
    log.now += 10  # it took that long
    log.commit()
    second = log.here
    begin()
    log.query("create table more (id int)", "shop")
    log.now += 1
    begin()
    log.query("BEGIN")
    log.rows("shop", 6)
    log.query("COMMIT")
    end = log.here
    series = log.close()

    def look(sink=None, **goal):
        return replay(series, {"shop": start}, Goal(**goal), sink)

    began = datetime.fromtimestamp(T0, timezone.utc)
    # Within a second, nobody can tell what was first.
    for seconds, transactions in ((9, 0), (10, 0), (11, 1)):
        found = look(time=began + timedelta(seconds=seconds, microseconds=5))
        assert (found.transactions, found.statements, found.found) == (transactions, 0, True)
    assert look(time=began + timedelta(seconds=11)).end == second
    whole = look(time=began + timedelta(seconds=20))
    assert (whole.transactions, whole.statements, whole.found) == (3, 1, False)
    assert whole.end == end and whole.last[0] == began + timedelta(seconds=12)
    notes = Notes()
    assert look(notes, position=second).transactions == 1
    assert notes.seen == ["rows 1", "commit", "commit"]
    with pytest.raises(BinlogError, match="in the middle"):
        look(position=Position.of(second.file, second.offset - 3))
    assert binlog.check_archive(folder) == []


def test_goals(folder):
    log = Log(folder)
    start = log.here
    log.transaction("shop")
    second = log.here
    log.begin(500)
    log.query("BEGIN")
    log.rows("shop", 5)
    inside = log.here
    log.commit()
    end = log.here
    series = log.close()
    second_at = datetime.fromtimestamp(T0 + 1, timezone.utc)

    def count(**goal) -> tuple[int, bool]:
        found = replay(series, {"shop": start}, Goal(**goal))
        return found.transactions, found.found

    assert count() == (2, False)
    assert count(position=second) == (1, True)
    assert count(position=end) == (2, False)
    assert count(time=second_at + timedelta(microseconds=500)) == (1, True)
    assert count(time=second_at + timedelta(microseconds=501)) == (2, False)
    assert count(time=second_at) == (1, True)
    with pytest.raises(BinlogError, match="in the middle of a transaction"):
        count(position=inside)


def test_a_transaction_that_is_cut_off(folder):
    log = Log(folder)
    start = log.here
    end = log.transaction("shop")
    log.begin()
    log.query("BEGIN")
    log.rows("shop", 5)
    notes = Notes()
    found = replay(log.close(), {"shop": start}, sink=notes)
    assert found.transactions == 1 and found.end == end
    assert notes.seen.count("rows 1") == 1


def test_databases_come_and_go(folder):
    log = Log(folder)
    start = log.here
    log.ddl("create database `new one`", "new one")
    log.transaction("new one")
    log.ddl("drop database shop", "shop")
    log.transaction("shop")
    log.ddl("create database secret", "secret")
    log.transaction("secret")
    log.ddl("create user joe", "")
    log.ddl("analyze table shop.t", "")
    series = log.close()
    notes = Notes()
    found = replay(series, {"shop": start}, sink=notes, never=["secret"])
    assert [n for n in notes.seen if n not in ("commit", "rows 1")] == [
        "create database `new one`",
        "drop database shop",
    ]
    assert notes.seen.count("rows 1") == 1
    assert (found.created, found.accounts) == (["new one"], 1)
    notes = Notes()
    replay(series, {"shop": start}, sink=notes, others=False)
    assert "create database `new one`" not in notes.seen


def test_what_cannot_be_replayed(folder):
    for sql, words in (
        ("insert into t values (1)", "binlog_format was not ROW"),
        ("alter table t import tablespace", "was imported"),
        ("rename table t to other.t", "moves something between"),
        ("XA COMMIT X'61',X'',1", "was prepared before this"),
    ):
        path = folder / str(len(sql))
        path.mkdir()
        log = Log(path)
        start = log.here
        log.ddl(sql)
        with pytest.raises(BinlogError, match=words):
            replay(log.close(), {"shop": start})


def test_drop_of_tables_in_several_databases(folder):
    log = Log(folder)
    start = log.here
    log.ddl("DROP TABLE `a`,`other`.`b`,`c` /* generated by server */")
    notes = Notes()
    replay(log.close(), {"shop": start}, sink=notes)
    assert "DROP TABLE IF EXISTS `shop`.`a`, `shop`.`c`" in notes.seen


def test_statements_in_parts():
    """Rows of other databases go, and what is left has to end where the statement ended."""

    def table_map(number: int, name: bytes) -> Event:
        body = number.to_bytes(6, "little") + b"\1\0" + bytes([len(name)]) + name + b"\0"
        return Event(TABLE_MAP, T0, 1, 0, 0, body)

    def rows(number: int, ends: int) -> Event:
        return Event(WRITE_ROWS, T0, 1, 0, 0, number.to_bytes(6, "little") + bytes([ends, 0]))

    parts = Assembler(checksum=True)
    wanted = {"shop"}.__contains__
    for event in (table_map(1, b"shop"), table_map(2, b"other"), rows(1, 0), rows(1, 0)):
        assert parts.add(event, wanted) == (None, False)
    found, ends = parts.add(rows(2, 1), wanted)
    assert ends and not parts.busy
    assert [raw[4] for raw in found.events] == [TABLE_MAP, WRITE_ROWS, WRITE_ROWS]
    flags = [raw[binlog.HEADER_SIZE + 6] for raw in found.events[1:]]
    assert flags == [0, 1]
    for raw in found.events:
        assert zlib.crc32(raw[:-4]) == struct.unpack("<I", raw[-4:])[0]


def test_commit_times():
    event = Event(GTID, T0, 1, 0, 0, bytes(25) + b"\x02" + bytes(16) + bytes(6) + b"\x80")
    assert committed_at(event) == datetime(1970, 1, 1, tzinfo=timezone.utc)
    assert committed_at(Event(162, T0, 1, 0, 0, bytes(20))).timestamp() == T0


def test_names_of_xa_transactions():
    expected = struct.pack("<III", 7, 1, 2) + b"abc"
    assert _xa_key("XA COMMIT X'61',X'6263',7") == expected
    assert _xa_key("xa rollback 'a','bc',7") == expected
    assert _xa_key("XA COMMIT X'61',X'',1") == struct.pack("<III", 1, 1, 0) + b"a"


def test_inflate():
    packed = b"\x82" + (5).to_bytes(2, "big") + zlib.compress(b"hello")
    assert inflate(packed) == b"hello"
    for wrong in (b"", b"\x00abc", packed[:-3], b"\x82\0\x07" + packed[3:]):
        with pytest.raises(BinlogError):
            inflate(wrong)


# ----------------------------------------------------------------------------- statements


@pytest.mark.parametrize(
    ("sql", "kind", "databases"),
    [
        ("create table t (id int)", OBJECT, ["shop"]),
        ("CREATE TABLE `crm`.`t` (id int)", OBJECT, ["crm"]),
        ("create table if not exists crm . t (a int)", OBJECT, ["crm"]),
        ("/*!40000 ALTER TABLE `t` DISABLE KEYS */", OBJECT, ["shop"]),
        ("/* from app */ -- and\n create /* x.y */ index i on crm.t (a)", OBJECT, ["crm"]),
        ("alter table t rename to crm.u", OBJECT, ["shop", "crm"]),
        ("alter table t rename column a to b, add c int", OBJECT, ["shop"]),
        ("alter table t rename index a to b, rename as crm.t2", OBJECT, ["shop", "crm"]),
        ("alter table t comment 'rename to crm.x'", OBJECT, ["shop"]),
        ("alter table t exchange partition p with table crm.u", OBJECT, ["shop", "crm"]),
        ("rename table a to b, crm.c to other.d", OBJECT, ["shop", "crm", "other"]),
        ("drop table if exists a, crm.b", OBJECT, ["shop", "crm"]),
        ("truncate crm.t", OBJECT, ["crm"]),
        ("DELETE FROM `crm`.`mem`", OBJECT, ["crm"]),
        ("create definer=`table`@`%` trigger crm.g after insert on t for each row set @a = 1",
         OBJECT, ["crm"]),
        ("create definer = current_user() sql security invoker view v as select * from crm.t",
         OBJECT, ["shop"]),
        ("create or replace algorithm=undefined view crm.v as select 1", OBJECT, ["crm"]),
        ("create unique index i on `crm`.`t` (a)", OBJECT, ["crm"]),
        ("drop index i on crm.t", OBJECT, ["crm"]),
        ("alter event e rename to crm.e", OBJECT, ["shop", "crm"]),
        ("create sequence crm.s", OBJECT, ["crm"]),
        ("create function f() returns int return 1", OBJECT, ["shop"]),
        ("create function f returns string soname 'f.so'", SERVER, []),
        ("create database crm character set latin1", DATABASE, ["crm"]),
        ("alter database character set latin1", DATABASE, ["shop"]),
        ("alter schema `character` collate utf8mb4_bin", DATABASE, ["character"]),
        ("drop database if exists `cr``m`", DATABASE, ["cr`m"]),
        ("create tablespace x add datafile 'x.ibd'", SERVER, []),
        ("grant select on *.* to joe", ACCOUNT, []),
        ("rename user a to b", ACCOUNT, []),
        ("set password for joe = 'x'", ACCOUNT, []),
        ("flush tables", UPKEEP, []),
        ("XA START X'61',X'',1", TRANSACTION, []),
        ("insert into crm.t values (1)", CHANGE, ["crm"]),
        ("update low_priority crm.t set a = 1", CHANGE, ["crm"]),
        ("load data infile 'x' into table t", CHANGE, ["shop"]),
        ("delete from t where a = 1", CHANGE, ["shop"]),
    ],
)  # fmt: skip
def test_what_a_statement_is_about(sql, kind, databases):
    found = describe(sql, "shop")
    assert (found.kind, found.databases) == (kind, databases)


def test_quotes_depend_on_the_session():
    assert describe('create table "crm"."t" (a int)', "shop", ansi_quotes=True).databases == ["crm"]
    text = r"alter table t comment '\', rename to crm.t -- '"
    assert describe(text, "shop").databases == ["shop"]
    assert describe(text, "shop", no_backslash=True).databases == ["shop", "crm"]


def test_details_of_statements():
    assert describe("create table t (a int) start transaction", "shop").keeps_open
    assert describe("create table t like crm.u", "shop").reads == ["crm"]
    assert describe("alter table t import tablespace", "shop").imports
    assert describe("create tablespace x add datafile '/data/x.ibd'", "shop").path
    assert describe("drop temporary table t", "shop").temporary


def test_a_quick_look_for_statements(folder):
    def event(sql: str) -> bytes:
        body = struct.pack("<IIBHH", 1, 0, 4, 0, 0) + b"shop\0" + sql.encode()
        return Event(QUERY, T0, 1, 0, 0, body).packed(True)

    assert changes_rows(event("INSERT INTO t VALUES (1)"))
    assert changes_rows(event("/* app */ update t set a = 1"))
    assert not changes_rows(event("BEGIN"))
    assert not changes_rows(event("DELETE FROM `shop`.`mem`"))
    assert not changes_rows(event("create table inserted (a int)"))


def test_stop_ends_a_file(folder):
    log = Log(folder)
    log.add(STOP, b"")
    log.open("binlog.000002")
    log.transaction("shop")
    series = log.close()
    assert len(series.files[1]) == 1
    assert len(list(series.events(Position.of("binlog.000001", 4)))) == 8


# ----------------------------------------------------------------------------- health and config


@pytest.fixture
def cfg(tmp_path):
    return Config.model_validate(
        {
            "source": {"engine": "mysql", "host": "db", "port": 3306, "user": "u"},
            "backup": {"storage": str(tmp_path)},
            "binlog": {},
        }
    )


def save_run(storage: Path, when: int, position: Position, server: str, created: int) -> Run:
    started = datetime.fromtimestamp(when, timezone.utc)
    run = make_run(storage, started, source="u@db:3306/", databases=("shop",))
    mark = Mark(server, created, position).dump()
    run.data |= {"engine": "mysql", "binlog": mark, "server_version": "8.4.0"}
    run.files[0] |= {"kind": "dump", "database": "shop", "binlog": {**mark, "at": iso(started)}}
    run.save()
    return run


def receiver_says(cfg, server: str, **news) -> None:
    now = iso(utcnow())
    state = {"server": server, "covered_until": now, "covered_seen_at": now, **news}
    save_state(cfg.backup.storage, cfg.source.key, binlog.RECEIVER_STATE, state)


def test_health(cfg, folder, tmp_path):
    began = int(utcnow().timestamp()) - 4000
    health = check_health(cfg).wal
    assert health.since is None
    problems = check_health(cfg).problems
    assert any("no binary log has been received yet; run" in p for p in problems)

    log = Log(folder, began=began)
    first = save_run(tmp_path, began + 10, log.here, folder.name, began)
    log.transaction("shop")
    second = save_run(tmp_path, began + 100, log.here, folder.name, began)
    log.transaction("shop")
    log.writer.pack()
    receiver_says(cfg, folder.name)
    health = check_health(cfg)
    assert health.problems == []
    assert health.wal.since == first.started_at and health.wal.missing is None
    assert health.as_dict()["binlog"]["recoverable_until"]
    assert "backup_guard_binlog_complete{" in render_metrics(cfg, health)
    assert "of binary log" in "\n".join(health.summary_lines())

    # A statement that changed rows, after the newest backup and then before it.
    receiver_says(cfg, folder.name, statement_at=str(log.here), statement_seen_at=iso(utcnow()))
    assert "a statement changed rows" in check_health(cfg).problems[0]
    receiver_says(
        cfg, folder.name, statement_at="binlog.000001:150", statement_seen_at=iso(utcnow())
    )
    assert check_health(cfg).problems == []

    # A dump that could not get its position.
    second.files[0].pop("binlog")
    second.save()
    assert "was dumped without its position" in check_health(cfg).problems[0]
    second.data["binlog"] = None
    second.save()
    assert "does not know its position" in check_health(cfg).problems[0]
    delete_run(second)
    assert "at binlog.000001:150, where a statement" in check_health(cfg).problems[0]
    receiver_says(cfg, folder.name)
    assert check_health(cfg).problems == []

    # Receiving began anew.
    log.close()
    newer = Log(folder, "binlog.000007", began=began + 500)
    newer.transaction("shop")
    newer.close()
    assert "has a hole at binlog.000001:" in check_health(cfg).problems[0]

    receiver_says(
        cfg, folder.name, covered_seen_at=iso(utcnow() - timedelta(hours=1)), error="gone"
    )
    assert any("last complete 1h" in p and "gone" in p for p in check_health(cfg).problems)


def test_which_backup_to_start_from(folder, tmp_path):
    log = Log(folder)
    one = save_run(tmp_path, T0, log.here, folder.name, T0)
    log.transaction("shop")
    middle = log.here
    log.transaction("shop")
    two = save_run(tmp_path, T0 + 100, log.here, folder.name, T0)
    log.transaction("shop")
    log.close()
    runs = [one, two]
    assert choose_run(runs, Goal()) is two
    assert choose_run(runs, Goal(position=middle)) is one
    assert choose_run(runs, Goal(time=two.started_at - timedelta(seconds=1))) is one
    assert choose_run(runs, Goal(time=one.started_at - timedelta(seconds=1))) is None
    plan = make_plan(two, folder, Goal())
    assert plan.found.transactions == 1
    for run, goal, words in (
        (two, Goal(position=middle), "start from an older one"),
        (one, Goal(time=one.started_at + timedelta(days=1)), "--to-latest recovers"),
    ):
        with pytest.raises(BinlogError, match=words):
            make_plan(run, folder, goal)
    later = one.started_at + timedelta(days=1)
    assert make_plan(one, folder, Goal(time=later), covered_until=later).found.transactions == 3
    with pytest.raises(BinlogError, match="crm is not in backup"):
        make_plan(two, folder, Goal(), ["crm"])


@pytest.mark.parametrize("engine", ["postgresql", "oracle"], ids=["pg", "ora"])
def test_binlog_is_for_mysql(engine, tmp_path):
    source = {"engine": engine, **({"service": "X"} if engine == "oracle" else {})}
    with pytest.raises(ValueError, match="binlog is for MySQL and MariaDB"):
        Config.model_validate(
            {"source": source, "backup": {"storage": str(tmp_path)}, "binlog": {}}
        )
