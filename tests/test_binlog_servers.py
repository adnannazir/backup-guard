"""Recovery of MySQL and MariaDB to an exact moment, against two real servers.

These tests need both servers for themselves, because databases keep their names in a recovery.
Run them one after the other, and not next to test_mysql.py.
"""

from __future__ import annotations

import contextlib
import gzip
import json
import os
import random
import re
import shutil
import subprocess
import threading
import time
from datetime import timedelta

import pymysql
import pytest
import yaml
from click.testing import CliRunner

from backup_guard import binlog, binlog_receiver, mysql_recovery, mysql_recovery_test
from backup_guard.backup import run_backup
from backup_guard.binlog import Position
from backup_guard.binlog_replay import Goal
from backup_guard.binlog_stream import server_position
from backup_guard.cli import main
from backup_guard.config import Config, load_config
from backup_guard.crypto import decrypt_file, generate_key, is_sealed, keyring, plain_name
from backup_guard.cycle import do_restore_test
from backup_guard.doctor import examine
from backup_guard.manifest import list_runs, utcnow
from backup_guard.mysql_recovery_test import run_recovery_test
from backup_guard.mysqltools import SYSTEM_DATABASES, query, quote, utc_now
from backup_guard.report import render_html
from backup_guard.restore_test import run_restore_test
from backup_guard.retention import delete_run
from backup_guard.status import check_health
from backup_guard.verify import verify_run

from . import mysql_servers
from .conftest import files_with
from .mysql_servers import count_to
from .test_remote import config as bucket_config
from .test_remote import keys, needs_s3, remote  # noqa: F401

pytestmark = pytest.mark.mysql


@pytest.fixture(scope="module")
def _pair():
    source = mysql_servers.Server(mysql_servers.SOURCE)
    source.run("set global log_bin_trust_function_creators = 1", "set global binlog_format = ROW")
    scratch = mysql_servers.Server(mysql_servers.SCRATCH)
    for server in (source, scratch):  # so that new programs can pass on all names
        if not server.mariadb and server.number < (8, 0):
            server.run(
                "set global character_set_client = utf8mb4",
                "set global character_set_connection = utf8mb4",
                "set global character_set_results = utf8mb4",
            )
    return source, scratch


def _empty(server) -> None:
    names = [n for n in server.databases() if n.lower() not in SYSTEM_DATABASES]
    with server.connect() as conn:
        query(conn, "set foreign_key_checks = 0")
        for name in names:
            query(conn, f"drop database {quote(name)}")


@pytest.fixture
def source(_pair):
    _empty(_pair[0])
    yield _pair[0]
    _empty(_pair[0])


@pytest.fixture
def scratch(_pair):
    _empty(_pair[1])
    yield _pair[1]
    _empty(_pair[1])


@pytest.fixture
def cfg(source, scratch, tmp_path, monkeypatch):
    monkeypatch.setenv("BINLOG_TEST_PASSWORD", source.endpoint.password)
    where = source.endpoint
    return Config.model_validate(
        {
            "source": {
                "engine": source.engine,
                "host": where.host,
                "port": where.port,
                "user": where.user,
                "password_env": "BINLOG_TEST_PASSWORD",
                "exclude": ["left_out"],
            },
            "backup": {"storage": str(tmp_path / "backups"), "min_free_space_gb": 0},
            "restore_test": {"target": scratch.dsn},
            "binlog": {},
        }
    )


class Receiving:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.stop = threading.Event()
        self.receiver = binlog_receiver.BinlogReceiver(cfg)
        self.thread = threading.Thread(target=self.receiver.run, args=(self.stop,))

    def __enter__(self) -> Receiving:
        self.thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop.set()
        self.thread.join(30)
        assert not self.thread.is_alive()

    def wait_for(self, position: Position, seconds: float = 60) -> None:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            state = binlog.receiver_state(self.cfg.backup.storage, self.cfg.source.key) or {}
            if text := state.get("position"):
                file, _, offset = text.rpartition(":")
                if position <= Position.of(file, int(offset)):
                    return
            time.sleep(0.2)
        raise AssertionError(f"{position} did not arrive: {state}")


@pytest.fixture
def receiving(cfg, source):
    source.run("flush binary logs")
    with Receiving(cfg) as receiving:
        with source.connect() as conn:
            receiving.wait_for(server_position(conn))
        yield receiving


def _definition(conn, what: str, database: str, name: str) -> str:
    row = query(conn, f"show create {what} {quote(database)}.{quote(name)}")[0]
    text = next(str(value) for value in row[1:] if "CREATE " in str(value).upper())
    # Numbers that were taken and never used are not in the log.
    return re.sub(r" AUTO_INCREMENT=\d+", "", " ".join(text.split()))


def state_of(server) -> dict:
    """Everything that can be seen in the databases of a server."""
    found = {}
    with server.connect() as conn:
        query(conn, "set time_zone = '+00:00'")
        for name in sorted(server.databases()):
            if name.lower() in SYSTEM_DATABASES or name in ("left_out", mysql_recovery.MARKER):
                continue
            conn.select_db(name)
            found[name, "database"] = query(
                conn,
                "select default_character_set_name, default_collation_name"
                " from information_schema.schemata where schema_name = %s",
                name,
            )
            for table, kind in query(
                conn,
                "select table_name, table_type from information_schema.tables"
                " where table_schema = %s",
                name,
            ):
                what = "view" if "VIEW" in kind else "table"
                found[name, table, "definition"] = _definition(conn, what, name, table)
                if what == "table":
                    rows = query(conn, f"select * from {quote(name)}.{quote(table)}")
                    found[name, table, "rows"] = sorted(rows, key=repr)
            for what, sql in (
                ("trigger", "select trigger_name from information_schema.triggers"
                 " where trigger_schema = %s"),
                ("event", "select event_name from information_schema.events"
                 " where event_schema = %s"),
                ("procedure", "select routine_name from information_schema.routines"
                 " where routine_type = 'PROCEDURE' and routine_schema = %s"),
                ("function", "select routine_name from information_schema.routines"
                 " where routine_type = 'FUNCTION' and routine_schema = %s"),
            ):  # fmt: skip
                for (item,) in query(conn, sql, name):
                    found[name, item, what] = _definition(conn, what, name, item)
    return found


def difference(one: dict, other: dict) -> list[str]:
    off = [k for k in {**one, **other} if one.get(k) != other.get(k)]
    return [f"{k}: {str(one.get(k))[:300]} / {str(other.get(k))[:300]}" for k in off]


def moment(source) -> tuple[Goal, Goal, dict]:
    """(the time, the position, what the server holds) of a moment in which nothing happens."""
    time.sleep(1.2)  # MariaDB has only seconds
    with source.connect() as conn:
        at, position = utc_now(conn), server_position(conn)
    state = state_of(source)
    time.sleep(1.2)
    return Goal(time=at), Goal(position=position), state


def recover_to(cfg, run, goal, scratch, databases=None) -> dict:
    _empty(scratch)
    mark = binlog.run_mark(run)
    folder = binlog.archive_folder(cfg.backup.storage, mark.server)
    plan = mysql_recovery.make_plan(run, folder, goal, databases, binlog.covered_until(cfg))
    lines = mysql_recovery.restore_server(plan, scratch.endpoint)
    print("\n".join([*plan.lines, *lines]))
    return state_of(scratch)


SHOP = """
create table customers (id int auto_increment primary key, name varchar(60) not null unique,
  country char(2) character set latin1 default 'PK',
  since timestamp(3) default current_timestamp(3))
create table `Order Lines` (id int auto_increment primary key, customer_id int, qty int,
  note text character set utf8mb4, twice int generated always as (qty * 2) stored,
  foreign key (customer_id) references customers (id) on delete cascade)
create table kinds (id int primary key, b longblob, vb varbinary(9), f double, fl float,
  n decimal(30, 10), d datetime(6), ts timestamp null, y year, bt bit(5), t text, e enum('a', 'b'),
  s set('x', 'y'), g point)
create table no_key (a int, b varchar(10), index (a))
create table log (id int auto_increment primary key, what varchar(100))
create trigger noted after insert on customers for each row insert into log (what) values (new.name)
insert into customers (name) values ('first'), ('second'), ('third ü')
insert into `Order Lines` (customer_id, qty, note) values (1, 1, 'a'), (2, 2, 'ذخیره 😀')
insert into kinds values (1, unhex('00ff270a5c2c281a0d'), unhex('0027'), 0.1, 0.1,
  12345678901234567890.0123456789, '2026-12-25 10:11:12.131415', '2026-06-01 00:00:00', 2026,
  b'10101', repeat('long ', 9000), 'b', 'x,y', st_geomfromtext('POINT(1 2)'))
insert into no_key values (1, 'a'), (1, 'a'), (2, null)
create view names as select id, name from customers
"""


def statements(text: str) -> list[str]:
    joined: list[str] = []
    for line in text.strip().splitlines():
        if line.startswith("  "):
            joined[-1] += " " + line.strip()
        else:
            joined.append(line)
    return joined


class Busy:
    """Changes rows all the time, in several databases at once."""

    def __init__(self, source, databases: list[str]) -> None:
        self.source, self.databases = source, databases
        self.stop = threading.Event()
        self.threads = [threading.Thread(target=self._work, args=(n,)) for n in range(3)]
        self.done = 0
        self.errors: list[Exception] = []

    def _work(self, number: int) -> None:
        rng = random.Random(number)
        with self.source.connect() as conn:
            while not self.stop.is_set():
                try:
                    query(conn, "begin")
                    for _ in range(rng.randint(1, 4)):
                        db = quote(rng.choice(self.databases))
                        name = os.urandom(6).hex()
                        query(conn, f"insert into {db}.customers (name) values (%s)", name)
                        query(
                            conn,
                            f"insert into {db}.`Order Lines` (customer_id, qty, note)"
                            f" select id, 3, name from {db}.customers where name = %s",
                            name,
                        )
                        query(
                            conn,
                            f"update {db}.no_key set b = %s where a = %s",
                            name[:8],
                            rng.randint(1, 3),
                        )
                        if rng.random() < 0.2:
                            query(
                                conn,
                                f"delete from {db}.customers where id > 3 order by id limit 2",
                            )
                    query(conn, "rollback" if rng.random() < 0.1 else "commit")
                    self.done += 1
                except conn.Error as exc:
                    # 1467 is how MariaDB reports a deadlock over the counter of an auto_increment.
                    if exc.args[0] not in (1213, 1205, 1020, 1467):
                        self.errors.append(exc)
                        return

    def __enter__(self) -> Busy:
        for thread in self.threads:
            thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop.set()
        for thread in self.threads:
            thread.join(30)
        assert not self.errors


ODD = "Odd`na-me ü"

LATER = [
    """
alter table customers add column email varchar(80) character set utf8mb4, add index (country)
update customers set email = concat(id, '@example.com')
create table copied as select id, name, email from customers
create table like_it like customers
insert into like_it select * from customers
alter table like_it rename to `Renamed`
rename table log to old_log
create table log (id int auto_increment primary key, what varchar(100), at datetime default now())
insert into customers (name) values ('after the trigger table changed')
truncate table copied
insert into copied (id, name) values (5, 'five')
create or replace view names as select id, upper(name) as name from customers
create procedure add_one(in n varchar(60)) begin insert into customers (name) values (n);
  update customers set country = 'DE' where name = n; end
call add_one('by procedure')
create function twice(n int) returns int deterministic return n * 2
create event nightly on schedule every 1 day starts '2030-01-01 00:00:00' do delete from log
create table parts (id int, v int) partition by range (id)
  (partition p0 values less than (100), partition p1 values less than (200))
insert into parts values (1, 1), (150, 2)
alter table parts drop partition p1
create temporary table tmp (id int)
insert into tmp values (1)
insert into no_key select id, 'tmp' from tmp
drop temporary table tmp
create table mem (id int) engine = memory
insert into mem values (1), (2)
create table myisam_one (id int primary key, v int) engine = myisam
insert into myisam_one values (1, 1), (2, 2)
""",
    """
drop trigger noted
drop event nightly
alter event if exists_not_there comment 'x'
drop table if exists copied, never_there
drop view names
create view names as select 1 as one
drop function twice
alter table kinds modify t longtext, modify fl double
update kinds set t = repeat('ü', 100), g = null
alter table customers drop index name
delete from customers where id = 1
analyze table customers
optimize table customers
""",
]


def play(source, database: str, text: str) -> None:
    with source.connect(database) as conn:
        for statement in statements(text):
            if "exists_not_there" in statement:
                continue
            query(conn, source.adapt(statement))


@pytest.fixture
def shops(source):
    names = ["one", ODD]
    for name in (*names, "left_out"):
        source.run(f"create database {quote(name)}")
        play(source, name, SHOP)
    source.run(f"create view one.over_there as select id from {quote(ODD)}.customers")
    return names


def test_recovery_to_several_moments(cfg, source, scratch, receiving, shops):
    with Busy(source, shops) as busy:
        time.sleep(1)
        run = run_backup(cfg)
        assert run.ok, run.data["errors"]
        assert verify_run(run)["ok"]
        time.sleep(2)
    assert busy.done > 20
    moments = [moment(source)]
    for number, text in enumerate(LATER):
        for name in (*shops, "left_out"):
            play(source, name, text)
        moments.append(moment(source))
        source.run(
            f"create database `new {number}` character set latin1 collate latin1_german1_ci",
            f"create table `new {number}`.t (a varchar(10))",
            f"insert into `new {number}`.t values ('x')",
            "flush binary logs",
        )
        with Busy(source, shops):
            time.sleep(1)
        moments.append(moment(source))
    source.run("drop database one", "create database one", "create table one.t as select 1 as a")
    moments.append(moment(source))
    with source.connect() as conn:
        receiving.wait_for(server_position(conn))
    time.sleep(6)  # until the time is covered, too
    for to_time, to_position, expected in moments:
        for goal in (to_time, to_position):
            assert difference(recover_to(cfg, run, goal, scratch), expected) == []
    assert difference(recover_to(cfg, run, Goal(), scratch), moments[-1][2]) == []


def test_moving_to_a_newer_server(cfg, source, scratch, receiving, shops):
    """Definitions look different there, but the rows are the same."""
    if source.number == scratch.number:
        pytest.skip("both servers have the same version")
    run = run_backup(cfg)
    assert run.ok, run.data["errors"]
    assert run_restore_test(cfg, run)["ok"]
    moments = []
    for number, text in enumerate(LATER):
        for name in shops:
            play(source, name, text)
        source.run(
            f"create table one.plain{number}"
            " (a varchar(5) character set utf8mb4, t timestamp, u timestamp null)"
        )
        moments.append(moment(source))
    with source.connect() as conn:
        receiving.wait_for(server_position(conn))

    def rows(state):
        return {key: value for key, value in state.items() if "rows" in key}

    for _, goal, expected in moments:
        found = recover_to(cfg, run, goal, scratch)
        assert found.keys() == expected.keys()
        assert difference(rows(found), rows(expected)) == []
        # MySQL 8.0 would choose something else for both, if nobody told it.
        assert "utf8mb4_0900" not in found["one", "plain0", "definition"]
        assert "ON UPDATE" in found["one", "plain0", "definition"]


def test_a_busy_server_is_not_held_up(cfg, source, receiving, shops):
    """A statement that waits for a row must not make everybody else wait for the backup."""
    runs, waited = [], []
    backup = threading.Thread(target=lambda: runs.append(run_backup(cfg)))
    change = "update one.kinds set y = 2020 where id = 1"
    blocked = threading.Thread(target=lambda: source.run(change))
    with source.connect() as holder:
        query(holder, "begin")
        query(holder, change)
        blocked.start()
        time.sleep(0.5)
        backup.start()
        for _ in range(12):
            began = time.monotonic()
            source.run("select count(*) from one.kinds")
            waited.append(time.monotonic() - began)
            time.sleep(0.5)
        query(holder, "commit")
    blocked.join()
    backup.join()
    assert max(waited) < 4, waited
    assert runs[0].ok and not binlog.unplaced(runs[0]), runs[0].data["errors"]


def test_a_lock_that_is_held_too_long(cfg, source, shops, receiving, monkeypatch, caplog):
    """When mysqldump is slow to connect, the backup goes on without a position."""
    if source.mariadb:
        pytest.skip("it needs no lock")
    monkeypatch.setattr("backup_guard.mysql.LOCK_HELD", 0.001)
    run = run_backup(cfg)
    assert run.ok and len(binlog.unplaced(run)) == 2
    assert "does not know its position" in caplog.text
    source.run("insert into one.no_key values (7, 'goes on')")


def test_the_weekly_test(cfg, source, scratch, receiving, shops):
    with Busy(source, shops):
        run = run_backup(cfg)
        assert run.ok, run.data["errors"]
        source.run("create database later", "create table later.t as select 5 as a")
        for _ in range(3):
            result = run_recovery_test(cfg, run)
            assert result["ok"], result
    assert {d["database"] for d in result["databases"]} == {"whole server", "later", *shops}
    assert {n for n in scratch.databases() if n not in SYSTEM_DATABASES} == set()


def test_a_weekly_test_that_fails(cfg, source, scratch, receiving, shops, monkeypatch):
    run = run_backup(cfg)
    recover = mysql_recovery_test.recover

    def and_lose_a_row(plan, server, **options):
        done = recover(plan, server, **options)
        with server.connect("one") as conn:
            query(conn, "delete from no_key limit 1")
        return done

    def and_break(plan, server, **options):
        recover(plan, server, **options)
        with server.connect() as conn:
            query(conn, "select * from one.not_there")

    for broken, name, what in (
        (and_lose_a_row, "one", "no_key"),
        (and_break, "whole server", "doesn't exist"),
    ):
        monkeypatch.setattr(mysql_recovery_test, "recover", broken)
        result = run_recovery_test(cfg, run)
        bad = {d["database"]: d["checks"][-1]["detail"] for d in result["databases"] if not d["ok"]}
        assert list(bad) == [name] and what in bad[name]
        assert not result["ok"]
        assert {n for n in scratch.databases() if n not in SYSTEM_DATABASES} == set()


def play_and_recover(cfg, source, scratch, receiving, work) -> None:
    """Back up, do some work, and compare the recovered server with the source."""
    run = run_backup(cfg)
    assert run.ok, run.data["errors"]
    work()
    with source.connect() as conn:
        receiving.wait_for(server_position(conn))
    expected = state_of(source)
    assert difference(recover_to(cfg, run, Goal(), scratch), expected) == []


def test_transactions_of_a_transaction_manager(cfg, source, scratch, receiving, shops):
    big = "insert into one.customers (name) select concat(%s, id) from one.customers"

    def work():
        with source.connect("one") as conn, source.connect(ODD) as other:
            query(conn, "xa start 'a', 'branch', 7")
            query(conn, big, "a")
            query(conn, "xa end 'a', 'branch', 7")
            query(conn, "xa prepare 'a', 'branch', 7")
            query(other, "xa start 'b'")
            query(other, "insert into customers (name) values ('b')")
            query(other, "xa end 'b'")
            query(other, "xa prepare 'b'")
            source.run("insert into one.no_key values (77, 'between')")
            query(conn, "xa commit 'a', 'branch', 7")
            query(other, "xa rollback 'b'")
            query(conn, "xa start 'c'")
            query(conn, "insert into no_key values (78, 'one phase')")
            query(conn, "xa end 'c'")
            query(conn, "xa commit 'c' one phase")
            query(conn, "xa start 'never committed'")
            query(conn, "insert into kinds (id) values (99)")
            query(conn, "xa end 'never committed'")
            query(conn, "xa prepare 'never committed'")

    try:
        play_and_recover(cfg, source, scratch, receiving, work)
    finally:
        if outlive_their_session(source):
            source.run("xa rollback 'never committed'")


def outlive_their_session(server) -> bool:
    """Before 5.7, MySQL gives up a prepared XA transaction when its connection ends."""
    return server.mariadb or server.number >= (5, 7)


def test_prepared_before_the_backup(cfg, source, scratch, receiving, shops):
    if not outlive_their_session(source):
        pytest.skip("there are no such transactions on this server")
    with source.connect("one") as conn:
        query(conn, "xa start 'early'")
        query(conn, "insert into no_key values (5, 'early')")
        query(conn, "xa end 'early'")
        query(conn, "xa prepare 'early'")
    run = run_backup(cfg)
    assert run.ok, run.data["errors"]
    source.run("xa commit 'early'")
    with source.connect() as conn:
        receiving.wait_for(server_position(conn))
    with pytest.raises(binlog.BinlogError, match="was prepared before"):
        recover_to(cfg, run, Goal(), scratch)
    assert scratch.databases() <= set(SYSTEM_DATABASES)  # found out before anything was touched


def test_rollbacks_with_tables_that_know_none(cfg, source, scratch, receiving, shops):
    if source.run(
        "show variables where variable_name = 'enforce_gtid_consistency' and value = 'ON'"
    ):
        pytest.skip("this server does not let a transaction mix such tables with others")
    source.run("create table one.plain (id int primary key) engine = myisam")

    def work():
        with source.connect("one") as conn:
            query(conn, "begin")
            query(conn, "insert into no_key values (50, 'gone')")
            query(conn, "insert into plain values (1)")
            query(conn, "savepoint here")
            query(conn, "insert into no_key values (51, 'gone')")
            query(conn, "insert into plain values (2)")
            query(conn, "rollback to savepoint here")
            query(conn, "insert into no_key values (52, 'gone')")
            query(conn, "rollback")
            query(conn, "begin")
            query(conn, "insert into no_key values (53, 'stays')")
            query(conn, "savepoint here")
            query(conn, "insert into no_key values (54, 'gone')")
            query(conn, "insert into plain values (3)")
            query(conn, "rollback to savepoint here")
            query(conn, "commit")

    play_and_recover(cfg, source, scratch, receiving, work)


def test_big_and_compressed(cfg, source, scratch, receiving, shops, monkeypatch):
    monkeypatch.setattr("backup_guard.binlog_replay.CHUNK", 1024 * 1024)
    names = {
        False: ("binlog_transaction_compression", "binlog_row_value_options"),
        True: ("log_bin_compress",),
    }[source.mariadb]
    source.run("set global max_allowed_packet = 1073741824")

    def work():
        with source.connect("one") as conn:
            for name in names:
                value = "'PARTIAL_JSON'" if "options" in name else 1
                if not source.mariadb and source.number < (8, 0):
                    continue
                try:
                    query(conn, f"set session {name} = {value}")
                except conn.Error:  # MariaDB has it for the server only
                    query(conn, f"set global {name} = {value}")
            size = 20_000_000 if source.mariadb or source.number >= (5, 7) else 1_000_000
            query(conn, "insert into kinds (id, b) values (2, %s)", os.urandom(size))
            query(conn, "insert into kinds (id, t) values (3, repeat('compress me ', 5000))")
            many = "create table many (id int primary key, a varchar(200), j json)"
            query(conn, source.adapt(many))
            query(
                conn,
                "insert into many select a.n * 1000 + b.n, repeat('x', 100),"
                f" %s from {count_to(59)} a, {count_to(900)} b",
                '{"a": [1, 2, 3], "b": "text"}',
            )
            query(conn, "update many set a = concat('y', id)")
            if source.mariadb or source.number >= (5, 7):
                query(conn, "update many set j = json_set(j, '$.a', id)")
            query(conn, "delete from many where id % 3 = 0")
            query(conn, "alter table many add column more int default 5")

    try:
        play_and_recover(cfg, source, scratch, receiving, work)
    finally:
        for name in names if source.mariadb else ():
            source.run(f"set global {name} = 0")


def test_other_settings_of_a_session(cfg, source, scratch, receiving, shops):
    """Statements have to run as they did, whatever their session had set."""

    def work():
        with source.connect("one") as conn:
            if source.mariadb:
                query(conn, "set session binlog_alter_two_phase = 1")
            elif source.number >= (8, 3) and query(conn, "select @@global.gtid_mode")[0][0] == "ON":
                query(conn, "set session gtid_next = 'AUTOMATIC:tagged'")
            query(conn, "alter table customers add column two int, add index (two)")
            query(conn, "insert into customers (name, two) values ('two phases', 2)")
            query(conn, "set session sql_mode = 'ANSI_QUOTES,NO_BACKSLASH_ESCAPES'")
            query(conn, 'create table "quoted" ("a b" varchar(9) default \'\\\')')
            query(conn, "set session sql_mode = 'NO_ZERO_DATE', time_zone = '+05:00'")
            query(conn, "create table times (a timestamp default '2026-06-01 10:00:00')")
            query(conn, "insert into times values ()")
            query(conn, "set session time_zone = 'SYSTEM', foreign_key_checks = 0")
            query(conn, "create table child (p int, foreign key (p) references not_yet (id))")
            query(conn, "create table not_yet (id int primary key)")
            query(conn, "set session auto_increment_increment = 5, auto_increment_offset = 3")
            query(conn, "alter table no_key add column id int auto_increment primary key")
            query(conn, source.adapt("create view later as select now(6) as n, 'ü' as u"))
        # Text in the character set of an old program.
        with source.endpoint.connect("one") as conn:
            query(conn, "set names latin1")
            conn.query(
                "create table `caf\u00e9` (a varchar(5) default 'n\u00e9e')".encode("latin-1")
            )
            conn.query("alter table `caf\u00e9` comment 'd\u00e9j\u00e0'".encode("latin-1"))
        with source.connect(ODD) as conn:  # a statement in one database about another
            query(conn, "create table one.from_elsewhere like one.customers")
            query(conn, "drop table one.log, customers, kinds")

    # MariaDB says nothing about a foreign key here, and MySQL needs the checks off.
    source.run(f"alter table {quote(ODD)}.`Order Lines` drop foreign key `{fk(source)}`")
    play_and_recover(cfg, source, scratch, receiving, work)


def fk(source) -> str:
    return source.run(
        "select constraint_name from information_schema.referential_constraints"
        f" where constraint_schema = '{ODD}'"
    )[0][0]


def test_rows_as_statements_are_refused(cfg, source, scratch, receiving, shops):
    run = run_backup(cfg)
    with source.connect("one") as conn:
        query(conn, "set session binlog_format = 'STATEMENT'")
        query(conn, "insert into no_key values (9, 'text')")
        position = server_position(conn)
    receiving.wait_for(position)
    with pytest.raises(binlog.BinlogError, match="binlog_format was not ROW"):
        recover_to(cfg, run, Goal(), scratch)
    health = check_health(cfg)
    assert "a statement changed rows" in health.wal.missing
    # The next backup is a new start.
    assert run_backup(cfg).ok
    assert check_health(cfg).wal.missing is None


def test_only_some_databases(cfg, source, scratch, receiving, shops):
    run = run_backup(cfg)
    source.run(
        "insert into one.no_key values (31, 'one')",
        f"insert into {quote(ODD)}.no_key values (32, 'odd')",
        f"drop table one.log, {quote(ODD)}.log",
        "create database another",
    )
    with source.connect() as conn:
        receiving.wait_for(server_position(conn))
    expected = {k: v for k, v in state_of(source).items() if k[0] == "one"}
    found = recover_to(cfg, run, Goal(), scratch, ["one"])
    # This view reads from the other database.
    expected.pop(("one", "over_there", "definition"))
    assert difference(found, expected) == []
    source.run(f"rename table one.no_key to {quote(ODD)}.moved")
    with source.connect() as conn:
        receiving.wait_for(server_position(conn))
    with pytest.raises(binlog.BinlogError, match="moves something between"):
        recover_to(cfg, run, Goal(), scratch, ["one"])
    expected = state_of(source)
    assert difference(recover_to(cfg, run, Goal(), scratch), expected) == []


def test_a_server_in_use_is_refused(cfg, source, scratch, receiving, shops):
    run = run_backup(cfg)
    folder = binlog.archive_folder(cfg.backup.storage, binlog.run_mark(run).server)
    with source.connect() as conn:
        receiving.wait_for(server_position(conn))
    plan = mysql_recovery.make_plan(run, folder, Goal())
    before = state_of(source)
    with pytest.raises(binlog.BinlogError, match="has databases already"):
        mysql_recovery.restore_server(plan, source.endpoint)
    assert difference(state_of(source), before) == []


def test_goals_that_cannot_be_reached(cfg, source, scratch, receiving, shops):
    source.run("insert into one.no_key values (1, 'before')")
    time.sleep(1.2)
    run = run_backup(cfg)
    early = run.started_at - timedelta(seconds=30)
    with source.connect("one") as conn:
        query(conn, "begin")
        for number in range(3):
            query(conn, "insert into no_key values (%s, 'together')", number)
        start = server_position(conn)
        query(conn, "commit")
        end = server_position(conn)
    receiving.wait_for(end)
    for goal, words in (
        (Goal(time=early), "start from an older one"),
        (Goal(time=utcnow() + timedelta(hours=1)), "does not reach"),
        (Goal(position=Position.of(end.file, end.offset + 5000)), "the binary log ends at"),
        (Goal(position=Position.of(end.file, end.offset - 60)), "in the middle of"),
        (Goal(position=Position.of("binlog.000000", 4)), "is before the position of"),
    ):
        with pytest.raises(binlog.BinlogError, match=words):
            recover_to(cfg, run, goal, scratch)
    assert recover_to(cfg, run, Goal(position=start), scratch) != state_of(source)
    assert difference(recover_to(cfg, run, Goal(position=end), scratch), state_of(source)) == []


# ----------------------------------------------------------------------------- receiving


def archive_of(cfg):
    return binlog.archives(cfg.backup.storage)[0]


def test_nothing_is_lost_when_the_receiver_stops(cfg, source, scratch, shops, monkeypatch):
    monkeypatch.setattr("backup_guard.binlog_receiver.PIECE_SIZE", 200_000)
    with Receiving(cfg) as first, source.connect() as conn:
        first.wait_for(server_position(conn))
        run = run_backup(cfg)
    for number in range(4):
        with Busy(source, shops):
            time.sleep(1)
        if number == 1:
            source.run("flush binary logs", "flush binary logs")
        with Busy(source, shops), Receiving(cfg):
            time.sleep(2)
    # As if it had been killed in the middle of an event.
    # The newest piece may have become full just then, so there may have to be another one.
    for _ in range(5):
        part = binlog.all_series(archive_of(cfg))[-1].last.path
        if part.suffix == ".part":
            break
        source.run("insert into one.no_key values (9, 'one more')")
        with Receiving(cfg) as again, source.connect() as conn:
            again.wait_for(server_position(conn))
    assert part.suffix == ".part"
    part.write_bytes(part.read_bytes()[:-7])
    expected = state_of(source)
    with Receiving(cfg) as last, source.connect() as conn:
        last.wait_for(server_position(conn))
    series = binlog.all_series(archive_of(cfg))
    assert len(series) == 1 and series[0].hole() is None
    assert binlog.check_archive(archive_of(cfg)) == []
    assert difference(recover_to(cfg, run, Goal(), scratch), expected) == []


def test_two_receivers(cfg, source, shops, receiving, caplog):
    with Receiving(cfg):
        time.sleep(1)
    assert "another process is receiving" in caplog.text


def test_a_log_that_was_deleted_too_early(cfg, source, scratch, shops):
    if source.run("show variables like 'slave_connections_needed_for_purge'"):
        # MariaDB keeps its log while no replica is connected. This turns that off.
        source.run("set global slave_connections_needed_for_purge = 0")
    with Receiving(cfg) as receiving, source.connect() as conn:
        receiving.wait_for(server_position(conn))
        old = run_backup(cfg)
    source.run("insert into one.no_key values (1, 'lost')", "flush binary logs")
    with source.connect() as conn:
        file = server_position(conn).file
        # Files that are still in use stay without a word, so this may take some seconds.
        while len(query(conn, "show binary logs")) > 1:
            query(conn, f"purge binary logs to '{file}'")
            time.sleep(0.5)
    source.run("insert into one.no_key values (2, 'after')")
    with Receiving(cfg) as receiving, source.connect() as conn:
        receiving.wait_for(server_position(conn))
        assert receiving.receiver.state["began_again_because"]
        assert len(binlog.all_series(archive_of(cfg))) == 2
        health = check_health(cfg)
        assert health.wal.missing and not health.ok
        with pytest.raises(binlog.BinlogError, match="began anew later"):
            recover_to(cfg, old, Goal(time=utcnow()), scratch)
        new = run_backup(cfg)
        source.run("insert into one.no_key values (3, 'later')")
        receiving.wait_for(server_position(conn))
        assert check_health(cfg).wal.missing is None
        found = recover_to(cfg, new, Goal(), scratch)
    assert difference(found, state_of(source)) == []


def test_a_log_that_begins_anew(cfg, source, scratch, shops):
    reset = "reset binary logs and gtids" if source.number >= (8, 4) else "reset master"
    reset = "reset master" if source.mariadb else reset
    with Receiving(cfg) as receiving, source.connect() as conn:
        receiving.wait_for(server_position(conn))
        first = run_backup(cfg)
        time.sleep(1.5)
        deadline = time.monotonic() + 60
        while True:
            try:
                query(conn, reset)
                break
            except pymysql.err.OperationalError as exc:
                # MariaDB 12 refuses while somebody reads the log.
                assert exc.args[0] == 4243 and time.monotonic() < deadline
            for number, *_, command in query(
                conn, "select id, command from information_schema.processlist"
            ):
                if command == "Binlog Dump":
                    with contextlib.suppress(pymysql.err.OperationalError):
                        query(conn, f"kill {number}")
        query(conn, "insert into one.no_key values (8, 'x')")
        while len(binlog.all_series(archive_of(cfg))) < 2 and time.monotonic() < deadline:
            time.sleep(0.5)
        receiving.wait_for(server_position(conn))
        with pytest.raises(binlog.BinlogError, match="does not reach"):
            recover_to(cfg, first, Goal(time=utcnow()), scratch)
        second = run_backup(cfg)
        query(conn, "insert into one.no_key values (9, 'y')")
        receiving.wait_for(server_position(conn))
    assert difference(recover_to(cfg, second, Goal(), scratch), state_of(source)) == []


def test_clean_up(cfg, source, shops, receiving):
    source.run("flush binary logs")
    with source.connect() as conn:
        receiving.wait_for(server_position(conn))
        old = run_backup(cfg)
        query(conn, "flush binary logs")
        query(conn, "flush binary logs")
        receiving.wait_for(server_position(conn))
        time.sleep(1.1)
        new = run_backup(cfg)
    folder = archive_of(cfg)
    storage = cfg.backup.storage
    binlog.prune_archive(folder, list_runs(storage))
    files = binlog.all_series(folder)[0].files
    assert min(files) == binlog.run_mark(old).position.number
    delete_run(old)
    count, reason, errors = binlog.prune_archive(folder, list_runs(storage))
    assert count >= 2 and not reason and not errors
    assert min(binlog.all_series(folder)[0].files) == binlog.run_mark(new).position.number
    # What is left is still enough.
    mark = binlog.run_mark(new)
    assert mysql_recovery.make_plan(new, folder, Goal()).start == mark.position


@pytest.mark.usefixtures("plain_files")
def test_damage_is_found(cfg, source, scratch, shops, receiving):
    source.run("flush binary logs")
    run = run_backup(cfg)
    source.run("insert into one.no_key values (7, 'x')", "flush binary logs")
    source.run("insert into one.no_key values (8, 'x')", "flush binary logs")
    with source.connect() as conn:
        receiving.wait_for(server_position(conn))
    folder = archive_of(cfg)
    number = binlog.run_mark(run).position.number
    piece = binlog.all_series(folder)[0].files[number + 1][0].path
    if source.mariadb or source.number >= (5, 6):
        raw = bytearray(gzip.decompress(piece.read_bytes()))
        raw[-20] ^= 1
        piece.write_bytes(gzip.compress(bytes(raw)))
        assert "does not match its checksum" in binlog.check_archive(folder)[0]
    else:  # there are no checksums in its log, but gzip has one
        raw = bytearray(piece.read_bytes())
        raw[-20] ^= 1
        piece.write_bytes(raw)
        assert "damaged" in binlog.check_archive(folder)[0]
    assert piece.name.removesuffix(".gz").rpartition(".")[0] in check_health(cfg).wal.missing
    with pytest.raises(binlog.BinlogError, match="cannot be used"):
        recover_to(cfg, run, Goal(time=utcnow()), scratch)
    assert run_backup(cfg).ok
    assert check_health(cfg).wal.missing is None


# ----------------------------------------------------------------------------- the whole tool


def file_config(cfg, tmp_path, **more) -> dict:
    data = cfg.model_dump(mode="json", exclude_defaults=True)
    data["binlog"] = {"offsite_every": "1s", **more.pop("binlog", {})}
    data.update(more)
    path = tmp_path / "backup-guard.yml"
    path.write_text(yaml.safe_dump(data))
    return path


def guard(path, *args, code=0):
    result = CliRunner().invoke(main, ["-c", str(path), *map(str, args)], catch_exceptions=False)
    assert result.exit_code == code, result.output
    return result.output


@needs_s3
@pytest.mark.usefixtures("plain_files")
def test_everything_from_the_command_line(
    cfg,
    source,
    scratch,
    shops,
    receiving,
    tmp_path,
    monkeypatch,
    remote,  # noqa: F811
    keys,  # noqa: F811
):
    receiving.__exit__()
    storage = tmp_path / "backups"
    bucket_config(tmp_path / "unused", remote)  # makes the bucket
    remote["encryption"] = {"recipients": [keys[0]]}
    path = file_config(cfg, tmp_path, remote=remote)
    monkeypatch.setenv("SCRATCH_PASSWORD", scratch.endpoint.password)
    empty = f"host={scratch.endpoint.host} user={scratch.endpoint.user}"
    print(guard(path, "doctor", code=1))  # no alert channel is set
    with Receiving(load_config(path)) as receiving, source.connect() as conn:
        receiving.wait_for(server_position(conn))
        out = guard(path, "run")
        assert "recovered to" in out, out
        source.run("insert into one.no_key values (41, 'late')")
        print(guard(path, "restore-test", "--binlog"))
        source.run("drop table one.no_key")
        end = server_position(conn)
        receiving.wait_for(end)
        deadline = time.monotonic() + 60
        while True:
            state = binlog.receiver_state(storage, cfg.source.key)
            pieces = [p for s in binlog.all_series(archive_of(cfg)) for p in s.pieces]
            sealed = pieces[-1].packed and pieces[-1].end >= end.offset
            if sealed and state.get("offsite_at"):
                break
            assert time.monotonic() < deadline, state
            time.sleep(0.5)
        time.sleep(3)
        expected = state_of(source)
        print(status := guard(path, "status"))
        assert "Recovery to any moment: from" in status and "binary log" in status
        assert "Last off-site copy of binary log" in status
        assert "backup_guard_binlog_complete{" in guard(path, "metrics")
        assert "Recovery to any moment" in render_html(check_health(load_config(path)))
        assert json.loads(guard(path, "status", "--json"))["binlog"]["recoverable_from"]
    args = ["restore-server", "--to", empty, "--password-env", "SCRATCH_PASSWORD"]
    out = guard(path, *args, "--to-latest")
    assert "replayed" in out
    assert difference(state_of(scratch), expected) == []
    out = guard(path, *args, "--to-latest", code=1)
    assert "has databases already" in out
    out = guard(path, *args, code=2)
    assert "choose one of" in out
    # Only the copy off-site is left.
    shutil.move(storage, tmp_path / "gone")
    fetched = tmp_path / "fetched"
    out = guard(path, "fetch", "--binlog", "-o", fetched, "--identity", keys[1])
    assert "piece(s) of binary log" in out
    run = next(p for p in fetched.iterdir() if (p / "manifest.json").exists())
    _empty(scratch)
    guard(tmp_path / "no-config.yml", *args, "--to-latest", "--from", run)
    assert difference(state_of(scratch), expected) == []
    _empty(scratch)
    guard(tmp_path / "no-config.yml", *args, "--to-position", str(end), "--from", run)
    assert difference(state_of(scratch), expected) == []


def test_a_backup_user_with_few_rights(cfg, source, scratch, shops, tmp_path, monkeypatch):
    monitor = "binlog monitor" if source.mariadb else "replication client"
    user = "few_rights"
    if (user,) in source.run("select user from mysql.user"):
        source.run(f"drop user {user}")
    source.run(f"create user {user} identified by 'x-P4ssw0rd-x'")
    rights = f"select, show view, trigger, event, process, {'reload, ' * (not source.mariadb)}"
    monkeypatch.setenv("FEW_RIGHTS", "x-P4ssw0rd-x")
    data = cfg.model_dump(mode="json", exclude_defaults=True)
    data["source"] |= {"user": user, "password_env": "FEW_RIGHTS"}
    few = Config.model_validate(data)
    try:
        source.run(f"grant {rights} {monitor} on *.* to {user}")
        texts = [text for ok, text in examine(few) if not ok]
        assert any("needs for binlog: REPLICATION SLAVE ON *.*" in text for text in texts), texts
        source.run(f"grant replication slave on *.* to {user}")
        texts = [text for ok, text in examine(few) if not ok]
        assert not any("binlog" in text for text in texts), texts
        with Receiving(few) as receiving, source.connect() as conn:
            receiving.wait_for(server_position(conn))
            run = run_backup(few)
            assert run.ok, run.data["errors"]
            assert not binlog.unplaced(run)
            source.run("insert into one.no_key values (6, 'x')")
            assert run_recovery_test(few, run)["ok"]
    finally:
        source.run(f"drop user {user}")


def test_by_hand(cfg, source, scratch, shops, receiving, tmp_path):
    """What the documentation says about recovery without backup-guard."""
    tool = shutil.which("mariadb-binlog" if source.mariadb else "mysqlbinlog")
    if not tool:
        pytest.skip("mysqlbinlog is not here")
    env = {**os.environ, "MYSQL_PWD": scratch.endpoint.password}

    def shell(command: str) -> str:
        command = ["bash", "-o", "pipefail", "-c", command]
        done = subprocess.run(command, env=env, capture_output=True, text=True)
        assert done.returncode == 0, done.stderr
        return done.stdout

    source.run("drop view one.over_there")
    with Busy(source, shops), source.connect() as conn:
        run = run_backup(cfg)
        for _ in range(3):
            time.sleep(1.5)
            query(conn, "flush binary logs")
    play(source, "one", LATER[0])
    with source.connect() as conn:
        receiving.wait_for(server_position(conn))
    expected = state_of(source)
    receiving.stop.set()
    receiving.thread.join(30)

    folder = tmp_path / "by-hand"
    folder.mkdir()
    pieces, dump = max(archive_of(cfg).glob("2*")), run.path / "one.sql.gz"
    if sealed := [path for path in (*pieces.iterdir(), *run.path.iterdir()) if is_sealed(path)]:
        opened = tmp_path / "opened"
        shutil.copytree(pieces, opened, ignore=shutil.ignore_patterns("*.age"))
        for path in sealed:
            decrypt_file(path, opened / plain_name(path.name), keyring.keys())
        pieces, dump = opened, opened / dump.name
    for number in sorted({path.name.split(".")[1] for path in pieces.iterdir()}):
        name = f"{folder}/binlog.{number}"
        if list(pieces.glob(f"binlog.{number}.*.gz")):
            shell(f"gunzip -c {pieces}/binlog.{number}.*.gz > {name}")
        if list(pieces.glob(f"binlog.{number}.*.part")):
            shell(f"cat {pieces}/binlog.{number}.*.part >> {name}")

    where = scratch.endpoint
    program = "mariadb" if source.mariadb else "mysql"
    client = f"{program} -h {where.host} -P {where.port} -u {where.user}"
    line = shell(f"gunzip -c {dump} | grep -a LOG_POS")
    file, position = re.search(r"LOG_FILE='(.+?)', \w+_LOG_POS=(\d+)", line).groups()
    files = " ".join(str(path) for path in sorted(folder.iterdir()) if path.name >= file)
    scratch.run("create database one")
    shell(f"gunzip -c {dump} | {client} one")
    shell(f"{tool} --database=one --start-position={position} {files} | {client}")
    wanted = {key: value for key, value in expected.items() if key[0] == "one"}
    assert difference(state_of(scratch), wanted) == []


def test_encrypted_backups_and_log(cfg, source, scratch, tmp_path):
    """Nothing readable is left, a restart needs no secret key, and all of it comes back."""
    word = b"Zebra-crossing-4711"
    key = tmp_path / "secret.key"
    recipients = {"recipients": [generate_key(key)]}
    data = cfg.model_dump(mode="json", exclude_none=True)
    data["backup"] |= {"encryption": recipients, "compress": 0}
    data["restore_test"]["enabled"] = False
    blind = Config.model_validate(data)
    data["backup"] = {**data["backup"], "encryption": {**recipients, "identity_file": str(key)}}
    data["restore_test"] = {**data["restore_test"], "enabled": True}
    cfg = Config.model_validate(data)

    source.run("create database app")
    source.run("create table words (id int primary key auto_increment, w text)", database="app")
    insert = "insert into words (w) select repeat('Zebra-crossing-4711 ', 20) from {} limit 500"
    source.run(insert.format("information_schema.columns"), database="app")
    keyring.clear()
    source.run("flush binary logs")
    for _ in range(2):
        with Receiving(blind) as receiving, source.connect() as conn:
            receiving.wait_for(server_position(conn))
            source.run(insert.format("information_schema.columns"), database="app")
            source.run("flush binary logs")
            receiving.wait_for(server_position(conn))
            assert not receiving.receiver.state.get("began_again_because")
    storage = cfg.backup.storage
    folder = binlog.archives(storage)[0]
    assert len(binlog.all_series(folder)) == 1 and binlog.check_archive(folder) == []
    pieces = binlog.all_series(folder)[0].pieces
    assert sum(p.packed for p in pieces) > 2
    assert all(p.path.name.endswith(".gz.age") for p in pieces if p.packed)

    run = run_backup(blind)
    assert run.ok and "not_read" in verify_run(run), run.data["errors"]
    assert files_with(storage, word) == []
    event = do_restore_test(cfg)
    assert event.ok, event.text()  # with the key, it can be tested
    with Receiving(cfg) as receiving, source.connect() as conn:
        receiving.wait_for(server_position(conn))
        source.run(insert.format("information_schema.columns"), database="app")
        source.run("flush binary logs")
        receiving.wait_for(server_position(conn))
        result = run_recovery_test(cfg, run)
        assert result["ok"], result
    assert files_with(storage, word) == []

    path = tmp_path / "backup-guard.yml"
    path.write_text(yaml.safe_dump(blind.model_dump(mode="json", exclude_none=True)))
    command = ["-c", str(path), "restore-server", "--to", scratch.dsn, "--to-latest"]
    keyring.clear()
    refused = CliRunner().invoke(main, command)
    assert refused.exit_code == 1 and "--identity" in refused.output
    done = CliRunner().invoke(main, [*command, "--identity", str(key)])
    assert done.exit_code == 0, done.output
    assert scratch.run("select count(*) from words", database="app") == [(2000,)]
