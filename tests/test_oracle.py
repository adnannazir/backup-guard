"""Oracle Database end to end, against two real servers (see oracle_servers.py).

A Data Pump job takes the better part of a minute on a small server, so tests that only look at
a backup share one.
"""

from __future__ import annotations

import contextlib
import gzip
import io
import json
import os
import re
import shutil
import socket
import socketserver
import ssl
import stat
import subprocess
import sys
import threading
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from backup_guard import oracle, oracletools, secrets
from backup_guard.backup import run_backup
from backup_guard.config import Config
from backup_guard.crypto import generate_key, keyring
from backup_guard.cycle import do_restore_test
from backup_guard.engine import engine_for
from backup_guard.manifest import Run, sha256_file
from backup_guard.oracletools import OracleFailed, file_size
from backup_guard.restore_test import RestoreTestError, run_restore_test
from backup_guard.tools import ToolError
from backup_guard.verify import verify_run

from . import oracle_servers
from .conftest import files_with
from .test_integration import checks_of, dump_of, invoke, write_config
from .test_remote import config as bucket_config
from .test_remote import keys, needs_s3, remote  # noqa: F401

pytestmark = pytest.mark.oracle

OBJECTS = "indexes, constraints, code"
IMPORT = "Data Pump import"


@pytest.fixture(scope="session")
def _oracle():
    return (
        oracle_servers.Server(oracle_servers.SOURCE),
        oracle_servers.Server(oracle_servers.SCRATCH),
    )


@pytest.fixture(scope="session")
def source(_oracle):
    return _oracle[0]


@pytest.fixture(scope="session")
def scratch(_oracle):
    return _oracle[1]


def unique(text: str) -> str:
    return f"{text}_{os.urandom(4).hex().upper()}"


@pytest.fixture
def names(source, scratch):
    """Gives names that no other test uses, and drops those schemas afterwards."""
    given = []

    def name(text: str) -> str:
        given.append(unique(text))
        return given[-1]

    yield name
    for server in (source, scratch):
        server.drop(*given)


def fill(server, db: str, other: str) -> None:
    """A bit of everything that an application may have in its schema."""
    server.create(other)
    server.run("create table people (id number primary key)", schema=other)
    server.run("insert into people values (1)", schema=other)
    server.create(db)
    server.run(
        f"grant references, select on {other}.people to {db}",
        # The author of a view or a job needs these directly, not through a role.
        f"grant create job, create table, create materialized view, create view,"
        f" create database link to {db}",
    )
    server.run(
        "create sequence numbers start with 500 cache 20",
        "create table customers (id number generated always as identity primary key,"
        " name varchar2(60 char) not null unique, country char(2) default 'PK',"
        " friend number, constraint knows foreign key (friend) references customers (id))",
        "insert into customers (name) select 'c' || level from dual connect by level <= 900",
        "update customers set friend = 901 - id",
        'create table "Order, Lines ü" (id number primary key, customer_id number,'
        " qty number(5) check (qty > 0), note nvarchar2(200),"
        " twice number generated always as (qty * 2) virtual, hidden number invisible,"
        " constraint of_customer foreign key (customer_id) references customers (id))",
        'insert into "Order, Lines ü" (id, customer_id, qty, note, hidden)'
        " select id, id, mod(id, 7) + 1, 'it''s ),(' || chr(10) || unistr('\\0630\\062E') || id, id"
        " from customers",
        'create index "by note" on "Order, Lines ü" (upper(note), qty desc)',
        "create bitmap index by_country on customers (country)"
        if server.major < 18
        else "create index by_country on customers (country)",
        "create table empty_one (id number, stuff clob)",
        "create table kinds (id number primary key, b blob, r raw(9), c clob, nc nclob, f float,"
        " bf binary_float, bd binary_double, n number(38, 10), d date, ts timestamp(9),"
        " tz timestamp with time zone, y interval year to month, s interval day to second,"
        " rid rowid, j varchar2(4000) check (j is json))",
        "insert into kinds values (1, hextoraw('00FF270A5C'), hextoraw('0027'), to_clob('x'),"
        " to_nclob('y'), 0.1, 1.5f, binary_double_infinity,"
        " 1234567890123456789012345678.0123456789, timestamp '2026-12-25 10:11:12',"
        " timestamp '2026-12-25 10:11:12.131415161',"
        " timestamp '2026-06-01 00:00:00 +05:00', interval '3-2' year to month,"
        " interval '4 5:06:07.89' day to second, null, '{\"a\": 1}')",
        "insert into kinds (id) values (2)",
        "declare big clob; begin select c into big from kinds where id = 1 for update;"
        " for i in 1 .. 60 loop dbms_lob.append(big, rpad('long ', 4000, 'z')); end loop; end;",
        "create table parts (id number, v number) partition by range (id) subpartition by hash (v)"
        " subpartitions 2 (partition small values less than (100),"
        ' partition "Rest" values less than (maxvalue))',
        "insert into parts select id, 1 from customers",
        "create table by_key (id number, v varchar2(20), constraint by_key_pk primary key (id))"
        " organization index including v overflow",
        "insert into by_key select id, name from customers where id < 50",
        "create global temporary table passing (id number) on commit preserve rows",
        "create type address as object (street varchar2(40), town varchar2(40),"
        " member function line return varchar2)",
        "create type body address as member function line return varchar2 is"
        " begin return street || ', ' || town; end; end;",
        "create type phones as table of varchar2(20)",
        "create table contacts (id number primary key, home address, numbers phones)"
        " nested table numbers store as contacts_numbers",
        "insert into contacts values (1, address('Canal 1', 'Springfield'), phones('12', '34'))",
        "create table documents (id number, doc xmltype)",
        "insert into documents values (1, xmltype('<a><b>1</b></a>'))",
        "create view names as select id, name from customers",
        "create view on_names as select id from names where id < 10 with read only",
        f"create view elsewhere as select id from {other}.people",
        "create materialized view log on customers with primary key",
        "create materialized view totals as select country, count(*) n from customers"
        " group by country",
        "create materialized view mirror refresh fast as select * from customers",
        "create materialized view daily refresh complete start with sysdate + 1 next sysdate + 1"
        " as select id from customers",
        "create synonym clients for customers",
        "create trigger tidy before insert on customers for each row begin"
        " :new.name := trim(:new.name); end;",
        "create function twice(a number) return number is begin return a * 2; end;",
        "create package code is\n  procedure note(t varchar2);\n"
        "  limit constant number := 7;\nend;",
        "create package body code is\n  -- a comment; with a semicolon\n"
        "  procedure note(t varchar2) is begin null; end;\nend;",
        "create procedure broken is begin nothing_like_this(1); end;",
        "comment on table customers is 'people; who ''buy'''",
        f"begin dbms_scheduler.create_job('{db}.NIGHTLY', job_type => 'PLSQL_BLOCK',"
        f" job_action => 'begin delete from {db}.empty_one; end;', repeat_interval =>"
        " 'FREQ=DAILY', start_date => systimestamp + 1, enabled => true); end;",
        "create type message as object (id number, text varchar2(80))",
        f"begin dbms_aqadm.create_queue_table('{db}.MESSAGES', '{db}.MESSAGE',"
        " multiple_consumers => true); end;",
        f"begin dbms_aqadm.create_queue('{db}.INBOX', '{db}.MESSAGES');"
        f" dbms_aqadm.start_queue('{db}.INBOX'); end;",
        # Only its owner can make a link.
        "create procedure make_link is begin execute immediate 'create database link far_away"
        " connect to someone identified by \"Link#passw0rd\" using ''nowhere/none'''; end;",
        "begin make_link; end;",
        "drop procedure make_link",
        f"grant select on customers to {other}",
        schema=db,
    )
    if server.major >= 23:
        server.run(
            "create table newer (id number primary key, ok boolean, v vector(3, float32), j json)",
            "insert into newer values (1, true, '[1, 2, 3]', '{\"a\": [1, null]}')",
            "create domain email as varchar2(100) constraint has_at check (email like '%@%')",
            "create table mails (id number primary key, address email)",
            "insert into mails values (1, 'someone@example.com')",
            schema=db,
        )


@pytest.fixture(scope="session")
def shop(source):
    """The schema that most tests read. Tests must not change it."""
    db, other = unique("SHOP"), unique("OTHER")
    fill(source, db, other)
    yield db
    source.drop(db, other)


@pytest.fixture
def small(source, names):
    """A schema that a test may change."""
    db = names("SMALL")
    source.create(db)
    source.run(
        "create table a (id number primary key, pad varchar2(200))",
        "create table b (id number primary key)",
        "insert into a select level, 'x' from dual connect by level <= 1000",
        "insert into b select id from a",
        schema=db,
    )
    return db


def make_config(tmp_path, server, target, databases, **extra) -> Config:
    os.environ["ORA_SOURCE_PW"] = server.endpoint.password
    data = {
        "source": {
            "engine": "oracle",
            "host": server.endpoint.host,
            "port": server.endpoint.port,
            "service": server.endpoint.service,
            "user": server.endpoint.user,
            "password_env": "ORA_SOURCE_PW",
            "databases": databases if databases == "all" else [databases, *extra.pop("more", ())],
        },
        "backup": {
            "storage": str(tmp_path / "backups"),
            "min_free_space_gb": 0.01,
            "include_globals": False,
        },
        "retention": {"daily": 2, "weekly": 0, "monthly": 0},
        "restore_test": {"target": target.dsn},
    }
    for section, values in extra.items():
        data[section] = {**data.get(section, {}), **values}
    return Config.model_validate(data)


def copies(server) -> list[str]:
    return [s for s in server.schemas() if s.startswith("BACKUP_GUARD_RT_")]


def good_backup(cfg):
    run = run_backup(cfg)
    assert run.ok, run.data["errors"]
    assert verify_run(run)["ok"]
    run.save()
    return run


def proven(cfg, run=None):
    result = run_restore_test(cfg, run or good_backup(cfg))
    assert result["ok"], result
    return result


def failed_backup(cfg) -> str:
    run = run_backup(cfg)
    assert run.status == "failed"
    return " ".join(run.data["errors"])


@pytest.fixture(scope="session")
def _shop_backup(tmp_path_factory, source, scratch, shop):
    root = tmp_path_factory.mktemp("shared")
    return good_backup(make_config(root, source, scratch, shop))


@pytest.fixture
def backup(tmp_path, _shop_backup):
    """A backup of `shop` that belongs to this test alone."""
    folder = tmp_path / "backups" / _shop_backup.run_id
    folder.parent.mkdir(mode=0o700)
    shutil.copytree(_shop_backup.path, folder)
    return Run.load(folder)


@pytest.fixture
def seen(monkeypatch):
    """The files that jobs use on the servers, and the log of each job."""
    found = []
    real = oracle.run_job

    def spy(server, conn, operation, dump_name, *args):
        entry = {"server": server, "operation": operation, "file": dump_name}
        found.append(entry)
        entry["log"] = real(server, conn, operation, dump_name, *args)
        return entry["log"]

    monkeypatch.setattr(oracle, "run_job", spy)
    return found


def nothing_left(seen) -> bool:
    for entry in seen:
        with entry["server"].connect() as conn:
            for name in (entry["file"], entry["file"].replace(".dmp", ".log")):
                if file_size(conn, entry["server"].directory, name) is not None:
                    return False
    return bool(seen)


# ----------------------------------------------------------------------------- the good case


def test_backup_verify_restore(tmp_path, source, scratch, shop, backup, seen):
    checks = [
        {
            "name": "view",
            "database": shop,
            "sql": "select case when count(*) = 900 then 1 else 0 end from names;",
        },
        {"name": "code", "database": shop, "sql": "select twice(4) - 7 from dual"},
        {
            "name": "type",
            "database": shop,
            "sql": "select 1 from contacts c where c.home.line() = 'Canal 1, Springfield'",
        },
    ]
    cfg = make_config(tmp_path, source, scratch, shop, restore_test={"checks": checks})
    dump = dump_of(backup, shop)
    assert backup.data["engine"] == "oracle"
    rows = dump["table_rows"]
    assert rows["CUSTOMERS"] == rows["Order, Lines ü"] == rows["PARTS"] == 900
    assert rows["EMPTY_ONE"] == rows["PASSING"] == 0
    assert set(rows) - {"PASSING"} == set(dump["exact_counts"])
    objects = dump["objects"]
    assert objects["view"] == 3 and objects["trigger"] == 1 and objects["job"] == 2
    assert objects["package"] == objects["package body"] == objects["function"] == 1

    found = checks_of(proven(cfg, backup), shop)
    assert f"{dump['tables'] - 1} exact match" in found["row counts"]["detail"]
    detail = found[IMPORT]["detail"]
    assert (
        "left out of this copy, because they would start to work: 1 database link, 2 job" in detail
    )
    assert "do not compile here" in detail and "BROKEN" in detail
    assert found["view"]["ok"] and found["code"]["ok"] and found[OBJECTS]["ok"]
    assert nothing_left(seen)


def test_every_value_survives(tmp_path, source, scratch, shop, backup, names):
    """A copy beside the original, in the same database."""
    path = write_config(tmp_path, make_config(tmp_path, source, scratch, shop))
    copy = names("COPY")
    output = invoke(path, "restore", "-d", shop, "--to", source.dsn, "--as", copy)
    assert "exact match" in output and OBJECTS in output and "2 job" in output
    original, restored = source.contents(shop), source.contents(copy)
    assert original == restored
    assert len(original["KINDS"]) == 2 and original["CONTACTS"][0][2] == ["12", "34"]
    # Everything in the copy uses the copy.
    assert not source.query(
        "select name from dba_dependencies where owner = :copy and referenced_owner = :db",
        copy=copy,
        db=shop,
    )
    assert not source.query("select 1 from dba_scheduler_jobs where owner = :copy", copy=copy)
    source.run("insert into customers (name) values ('  new ')", schema=copy)
    assert source.query("select name from customers where id > 900", schema=copy)[0] == ("new",)
    assert source.query("select numbers.nextval from dual", schema=copy)[0][0] >= 500
    assert source.query("select count(*) from customers", schema=shop) == [(900,)]
    # Nobody can log in to it until someone says how.
    status = "select account_status, authentication_type from dba_users where username = :copy"
    assert source.query(status, copy=copy) == [("LOCKED", "NONE")]


@pytest.mark.usefixtures("plain_files")
def test_disaster_recovery(tmp_path, source, scratch, names):
    """Accounts first, then the schema under its own name. Its jobs come back too."""
    db, role, reader = names("PAYROLL"), names("STAFF"), names("READER")
    password = oracle_servers.USER_PASSWORD
    source.run(
        f'create user {db} identified by "{password}" default tablespace users quota 90m on users',
        f"create role {role}",
        f"grant create session, create table to {role}",
        f"grant {role} to {db}",
        f"grant read on directory data_pump_dir to {db}",
        f'create user {reader} identified by "{password}"',
        f"grant create session to {reader}",
    )
    source.run(
        "create table t (id number primary key)",
        "insert into t select level from dual connect by level <= 7",
        f"grant select on t to {reader}",
        "create procedure rest is begin null; end;",
        f"begin dbms_scheduler.create_job('{db}.LATER', job_type => 'STORED_PROCEDURE',"
        " job_action => 'REST', start_date => systimestamp + 9, enabled => true); end;",
        schema=db,
    )
    try:
        settings = {"include_globals": True, "include_role_passwords": True}
        cfg = make_config(tmp_path, source, scratch, db, backup=settings)
        run = good_backup(cfg)
        assert dump_of(run, db)["objects"]["job"] == 1
        accounts = (run.path / "globals.sql").read_text()
        mine = statements_about(accounts, db, role, reader)
        assert len(mine) >= 8
        scratch.run(*mine)
        path = write_config(tmp_path, cfg)
        output = invoke(path, "restore", "-d", db, "--to", scratch.dsn)
        assert "the account was there already, without any objects" in output
        jobs = "select job_name, enabled from dba_scheduler_jobs where owner = :db"
        assert scratch.query(jobs, db=db) == [("LATER", "TRUE")]
        if source.major >= 23:  # shows the hashes to SYS only
            assert f'CREATE USER "{db}" NO AUTHENTICATION' in accounts
            scratch.run(
                *(f'alter user {u} identified by "{password}" account unlock' for u in (db, reader))
            )
        login = replace(scratch.endpoint, user=reader, password=password)
        with login.connect() as conn:
            assert conn.query(f"select count(*) from {db}.t") == [(7,)]
        with replace(login, user=db).connect() as conn:
            conn.run("begin rest; end;")
        quota = "select max_bytes from dba_ts_quotas where username = :db"
        assert scratch.query(quota, db=db) in ([(90 * 1024 * 1024,)], [(-1,)])
        # A second time, there is something in the way.
        output = invoke(path, "restore", "-d", db, "--to", scratch.dsn, code=1)
        assert "already exists" in output and "nothing was changed" in output
    finally:
        for server in (source, scratch):
            if server.query("select 1 from dba_roles where role = :role", role=role):
                server.run(f"drop role {role}")


def statements_about(accounts: str, *names: str) -> list[str]:
    text = re.sub(r"^(--|SET ).*\n", "", accounts, flags=re.M)
    return [s for s in re.split(r";\n", text) if any(f'"{n}"' in s for n in names)]


@pytest.mark.usefixtures("plain_files")
def test_without_compression(tmp_path, source, scratch, small):
    cfg = make_config(tmp_path, source, scratch, small, backup={"compress": 0})
    run = good_backup(cfg)
    assert dump_of(run, small)["name"] == f"{small}.dmp"
    proven(cfg, run)


def test_all_schemas_and_odd_names(tmp_path, source, scratch, names):
    wanted = [names(n) for n in ("a/b.c", "it's 5%", "Ünï & co")]
    for number, name in enumerate(wanted):
        source.create(name)
        source.run(
            "create table t (id number primary key)",
            f"insert into t select level from dual connect by level <= {number + 5}",
            "create view v as select id from t",
            schema=name,
        )
    cfg = make_config(tmp_path, source, scratch, wanted[0], more=wanted[1:])
    result = proven(cfg)
    assert [d["database"] for d in result["databases"]] == wanted
    engine = engine_for("oracle")
    listed = engine.databases(source.endpoint, [wanted[0]])
    assert set(wanted[1:]) <= set(listed)
    assert not {wanted[0], "SYS", "SYSTEM", "OUTLN", "XDB", "PDBADMIN"} & set(listed)


def test_writing_goes_on_during_the_backup(tmp_path, source, scratch, small):
    """The export is one moment in time, although rows come and go all the while."""
    stop = threading.Event()

    def write():
        with source.connect(small) as conn:
            number = 1000
            while not stop.is_set():
                number += 1
                conn.run("insert into a values (:n, 'new')", n=number)
                conn.run("insert into b values (:n)", n=number)
                conn.raw.commit()

    writer = threading.Thread(target=write)
    writer.start()
    try:
        cfg = make_config(tmp_path, source, scratch, small)
        run = good_backup(cfg)
    finally:
        stop.set()
        writer.join()
    rows = dump_of(run, small)["table_rows"]
    assert 1000 < rows["A"] == rows["B"] < source.query("select count(*) from a", small)[0][0]


# ----------------------------------------------------------------------------- secrets


@pytest.mark.usefixtures("plain_files")
def test_no_password_in_any_file(tmp_path, source, scratch, small, seen):
    user_password = oracle_servers.USER_PASSWORD
    source.run(f'alter user "{small}" identified by "{user_password}"')
    secrets.register_env("ORA_SOURCE_PW")  # as load_config() does
    cfg = make_config(tmp_path, source, scratch, small, backup={"include_globals": True})
    run = good_backup(cfg)
    result = proven(cfg, run)
    texts = [json.dumps(result), (run.path / "globals.sql").read_text(), json.dumps(run.data)]
    texts += [entry["log"] for entry in seen]
    dump = gzip.decompress((run.path / dump_of(run, small)["name"]).read_bytes())
    texts.append(dump.decode("latin-1"))
    for password in (source.endpoint.password, scratch.endpoint.password, user_password):
        assert not any(password in text for text in texts)
    # The hashes neither: Oracle marks the current ones with T: and S:
    assert not any(re.search(r"\b[ST]:[0-9A-F]{40}", text) for text in texts)
    assert f'CREATE USER "{small}" NO AUTHENTICATION' in texts[1]
    assert {stat.S_IMODE(p.stat().st_mode) for p in run.path.iterdir()} == {0o600}


@pytest.mark.parametrize("kind", ["USER", "SYSTEM_GRANT"])
def test_account_dropped_while_they_are_read(tmp_path, source, scratch, names, monkeypatch, kind):
    leaving, staying = names("LEAVING"), names("STAYING")
    for name in (leaving, staying):
        source.run(f"create user {name} no authentication", f"grant create session to {name}")
    real = oracletools.Connection.query

    def query(self, sql, **binds):
        if binds.get("kind") == kind and binds.get("name") == leaving:
            monkeypatch.undo()
            source.drop(leaving)
        return real(self, sql, **binds)

    monkeypatch.setattr(oracletools.Connection, "query", query)
    out = tmp_path / "globals.sql"
    engine_for("oracle").dump_globals(
        source.endpoint, out, make_config(tmp_path, source, scratch, staying)
    )
    text = out.read_text()
    assert leaving not in source.schemas() and leaving not in text
    assert f'CREATE USER "{staying}"' in text and f'GRANT CREATE SESSION TO "{staying}"' in text


# ----------------------------------------------------------------------------- finding faults


def test_restore_test_catches_what_is_missing(tmp_path, source, scratch, shop, backup):
    impossible = {"name": "impossible", "database": shop, "sql": "select 0 from dual"}
    broken = {"name": "broken", "database": shop, "sql": "select nothing from nowhere"}
    cfg = make_config(
        tmp_path, source, scratch, shop, restore_test={"checks": [impossible, broken]}
    )
    dump = dump_of(backup, shop)
    dump["table_rows"]["CUSTOMERS"] = 901
    dump["table_rows"]["GONE"] = 1
    dump["objects"]["trigger"] += 1
    found = checks_of(run_restore_test(cfg, backup), shop)
    assert "1 missing: GONE" in found["tables"]["detail"]
    assert "CUSTOMERS: 900 rows, backup had exactly 901" in found["row counts"]["detail"]
    assert "1 trigger instead of 2" in found[OBJECTS]["detail"]
    assert not found["impossible"]["ok"] and "ORA-00942" in found["broken"]["detail"]


@pytest.mark.usefixtures("plain_files")
def test_damaged_files_are_detected(tmp_path, source, scratch, shop, backup, seen):
    entry = dump_of(backup, shop)
    path = backup.path / entry["name"]
    whole = path.read_bytes()

    def problems(content: bytes) -> str:
        path.write_bytes(content)  # as if it had been written like this
        entry.update(size=path.stat().st_size, sha256=sha256_file(path))
        return " ".join(verify_run(backup)["problems"])

    assert problems(whole) == ""
    assert "cannot be unpacked" in problems(whole[: len(whole) // 2])
    assert "cannot be unpacked" in problems(whole[:500] + bytes(40) + whole[540:])
    plain = gzip.decompress(whole)
    half = plain[: len(plain) // 2]
    assert f"holds {len(half)} bytes instead of" in problems(gzip.compress(half))
    # Half a file must not pass a restore test either, whatever the manifest says.
    entry["plain_size"] = len(half)
    result = run_restore_test(make_config(tmp_path, source, scratch, shop), backup)
    assert not result["ok"] and not checks_of(result, shop)[IMPORT]["ok"]
    assert nothing_left(seen)


@pytest.mark.usefixtures("plain_files")
def test_missing_schema_fails_the_run_but_not_the_others(tmp_path, source, scratch, small):
    cfg = make_config(tmp_path, source, scratch, small.lower(), more=[small])
    errors = failed_backup(cfg)
    assert "there is no schema small" in errors and "usually in capitals" in errors
    files = {p.name for p in (tmp_path / "backups").glob("2*/*")}
    assert files == {"manifest.json", f"{small}~2.dmp.gz"}  # not only the case differs


def test_the_source_is_refused_as_scratch_server(tmp_path, source, scratch, small):
    cfg = make_config(tmp_path, source, source, small)
    run = good_backup(cfg)
    with pytest.raises(RestoreTestError, match="is the server being backed up"):
        run_restore_test(cfg, run)
    cfg.restore_test.allow_same_server = True
    proven(cfg, run)


def test_copy_is_dropped_even_when_the_test_breaks(
    tmp_path, source, scratch, shop, backup, monkeypatch
):
    def broken(*_args):
        raise RuntimeError("surprise")

    monkeypatch.setattr("backup_guard.restore_test.row_check", broken)
    before = set(copies(scratch))
    result = run_restore_test(make_config(tmp_path, source, scratch, shop), backup)
    assert "surprise" in checks_of(result, shop)["restore"]["detail"]
    mine = [c for c in set(copies(scratch)) - before if shop[:12] in c]
    assert not mine


def test_an_export_that_is_not_whole_fails(tmp_path, source, scratch, small, monkeypatch):
    """What Data Pump says about an export is compared with the server."""
    real = oracle.run_job

    def fewer(*args):
        return real(*args).replace("1000 rows", " 999 rows")

    monkeypatch.setattr(oracle, "run_job", fewer)
    cfg = make_config(tmp_path, source, scratch, small)
    assert "the export has 999 rows of A, the server 1000" in failed_backup(cfg)
    with source.connect() as conn:
        there = (oracle.list_tables(conn, small), oracle.object_counts(conn, small))
        with pytest.raises(ToolError, match=r"the export left out 1 table\(s\): B"):
            engine_for("oracle")._compare(conn, small, *there, {"A": 1000}, 0, cfg)


def test_changes_during_the_export_are_noticed(tmp_path, source, scratch, small, monkeypatch):
    real = oracle.run_job
    todo = ["create table surprise (id number)"]

    def run_job(*args):
        source.run(*todo, schema=small)
        todo.clear()  # the export may be tried again
        return real(*args)

    monkeypatch.setattr(oracle, "run_job", run_job)
    errors = failed_backup(make_config(tmp_path, source, scratch, small))
    assert "were created or dropped during the export; run it again" in errors


# ----------------------------------------------------------------------------- rights


def test_the_rights_in_the_docs_are_enough(tmp_path, source, scratch, small, names, seen):
    user = names("BACKUP_USER")
    password = oracle_servers.USER_PASSWORD
    for server in (source, scratch):
        server.run(
            f'create user {user} identified by "{password}" default tablespace users'
            " quota unlimited on users",
            f"grant create session, create table to {user}",
        )
    dsn = " ".join(
        f"{k}={v}"
        for k, v in vars(replace(scratch.endpoint, user=user)).items()
        if v and k != "password"
    )
    os.environ["ORA_SCRATCH_PW"] = password
    cfg = make_config(
        tmp_path,
        source,
        scratch,
        small,
        source={"user": user},
        restore_test={"target": dsn, "password_env": "ORA_SCRATCH_PW"},
        backup={"include_globals": True},
    )
    os.environ["ORA_SOURCE_PW"] = password
    path = write_config(tmp_path, cfg)
    assert "GRANT DATAPUMP_EXP_FULL_DATABASE TO" in invoke(path, "doctor", code=1)
    assert "DATAPUMP_EXP_FULL_DATABASE" in failed_backup(cfg)
    source.run(
        f"grant datapump_exp_full_database to {user}",
        f"grant read, write on directory data_pump_dir to {user}",
    )
    assert "GRANT DATAPUMP_IMP_FULL_DATABASE TO" in invoke(path, "doctor", code=1)
    scratch.run(
        f"grant datapump_imp_full_database to {user}",
        f"grant read, write on directory data_pump_dir to {user}",
    )
    time.sleep(1.1)
    proven(cfg)
    assert nothing_left(seen)
    output = invoke(path, "doctor", code=1)
    assert output.count("✗") == 1 and "✗ alert channels: none configured" in output, output


# ----------------------------------------------------------------------------- jobs


def test_a_job_that_takes_too_long_is_stopped(tmp_path, source, scratch, small, seen):
    cfg = make_config(tmp_path, source, scratch, small, backup={"timeout": "1s"})
    assert "was stopped after 1 seconds" in failed_backup(cfg)
    assert nothing_left(seen)
    assert not running_jobs(source, seen[-1]["file"])


def running_jobs(server, name: str, wait: float = 30) -> list[str]:
    """Jobs of the export that uses this file. One that was stopped needs a moment."""
    mark = name.split("_")[2][:8].upper()
    deadline = time.monotonic() + wait
    while (left := [j for j in server.jobs() if mark in j]) and time.monotonic() < deadline:
        time.sleep(0.5)
    return left


def test_a_killed_backup_stops_its_job(tmp_path, source, scratch, small):
    path = write_config(tmp_path, make_config(tmp_path, source, scratch, small))
    folder = tmp_path / "backups"
    folder.mkdir(mode=0o700)
    dump = f"backup_guard_{oracle._mark(f'{folder}:{folder.stat().st_ino}:{small}')}.dmp"
    code = "from backup_guard.cli import main; main()"
    proc = subprocess.Popen([sys.executable, "-c", code, "-c", str(path), "backup"])
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and not running_jobs(source, dump, 0):
        time.sleep(0.2)
    assert running_jobs(source, dump, 0)
    time.sleep(1)
    proc.terminate()
    assert proc.wait(timeout=90) == 143
    assert not running_jobs(source, dump)
    assert nothing_left([{"server": source.endpoint, "file": dump}])
    assert list(folder.glob("*.partial")) == []


def test_leftovers_of_a_crash_are_removed(tmp_path, source, scratch, small, seen, monkeypatch):
    """When the program and its connection are gone at once, nothing can clean up."""
    cfg = make_config(tmp_path, source, scratch, small)
    with monkeypatch.context() as patch:
        patch.setattr(oracle, "remove_files", lambda *args: None)
        patch.setattr(oracle, "read_file", lambda *args: 1 / 0)
        failed_backup(cfg)
    assert not nothing_left(seen)
    time.sleep(1.1)
    good_backup(cfg)
    assert len({entry["file"] for entry in seen}) == 1 and nothing_left(seen)


# ----------------------------------------------------------------------------- the command line


def test_cli_full_cycle(tmp_path, source, scratch, small):
    cfg = make_config(
        tmp_path,
        source,
        scratch,
        small,
        schedule={"report_path": str(tmp_path / "report" / "index.html")},
        metrics={"textfile": str(tmp_path / "backup-guard.prom")},
    )
    path = write_config(tmp_path, cfg)
    assert "restored and checked" in invoke(path, "run")
    page = (tmp_path / "report" / "index.html").read_text()
    assert "✓ Healthy" in page and "Oracle Database backups" in page
    metrics = (tmp_path / "backup-guard.prom").read_text()
    assert f'database="{small}"' in metrics and 'engine="oracle"' in metrics
    assert json.loads(invoke(path, "status", "--json"))["ok"] is True
    assert "verified 1 backup(s): ok" in invoke(path, "verify", "--all")


@needs_s3
def test_encrypted_offsite_copy(tmp_path, source, scratch, small, names, remote, keys):  # noqa: F811
    public, secret = keys
    encryption = {"recipients": [public], "identity_file": str(secret)}
    settings = {**remote, "encryption": encryption, "restore_test_every": "1d"}
    bucket_config(tmp_path / "unused", settings)  # makes the bucket
    cfg = make_config(tmp_path, source, scratch, small, remote=settings)
    path = write_config(tmp_path, cfg)
    output = invoke(path, "run")
    assert "copied off-site" in output and "fetched, restored" in output
    invoke(path, "fetch", "-o", str(tmp_path / "back"), "--identity", str(secret))
    folder = next((tmp_path / "back").glob("2*"))
    copy = names("FROMAFAR")
    invoke(path, "restore", "--from", str(folder), "-d", small, "--to", source.dsn, "--as", copy)
    assert source.contents(copy) == source.contents(small)


# ----------------------------------------------------------------------------- moving files


def test_files_of_every_size_arrive_whole(source, monkeypatch):
    monkeypatch.setattr(oracletools, "PIECE", 100_000)
    name = f"backup_guard_test_{os.urandom(4).hex()}.tmp"
    directory = source.endpoint.directory
    try:
        with source.connect() as conn:
            assert file_size(conn, directory, name) is None
            for size in (1, 32767, 32768, 99_999, 100_000, 100_001, 345_678):
                data = os.urandom(size)
                assert oracletools.write_file(conn, directory, name, io.BytesIO(data)) == size
                back = io.BytesIO()
                assert oracletools.read_file(conn, directory, name, back) == size
                assert back.getvalue() == data
    finally:
        oracletools.remove_files(source.endpoint, name)
    with source.connect() as conn:
        assert file_size(conn, directory, name) is None


def test_a_wrong_directory_gives_a_clear_error(tmp_path, source, scratch, small):
    cfg = make_config(tmp_path, source, scratch, small, source={"directory": "NOT_THERE"})
    path = write_config(tmp_path, cfg)
    assert "directory NOT_THERE of the source" in invoke(path, "doctor", code=1)
    assert "Data Pump did not start" in failed_backup(cfg)


def test_errors_name_no_password(source):
    with (
        pytest.raises(OracleFailed) as caught,
        replace(source.endpoint, password="wrong-password-1").connect(),
    ):
        pass
    assert caught.value.code == 1017 and "http" not in str(caught.value)


@pytest.fixture
def tls(tmp_path, source):
    """The same server behind a door that only speaks TLS: (port, file of its authority)."""
    x509 = pytest.importorskip("cryptography.x509")
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "localhost")])
    now = datetime.now(timezone.utc)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(now - timedelta(days=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]), False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), True)
        .sign(key, hashes.SHA256())
    )
    authority, both = tmp_path / "ca.pem", tmp_path / "server.pem"
    authority.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    both.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        + authority.read_bytes()
    )
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_cert_chain(both)

    def copy(one, other):
        with contextlib.suppress(OSError):
            while data := one.recv(65536):
                other.sendall(data)
        for end in (one, other):
            with contextlib.suppress(OSError):
                end.shutdown(socket.SHUT_RDWR)

    class Door(socketserver.BaseRequestHandler):
        def handle(self):
            with contextlib.suppress(OSError):
                inside = context.wrap_socket(self.request, server_side=True)
                where = (source.endpoint.host, source.endpoint.port)
                with inside, socket.create_connection(where) as server:
                    threading.Thread(target=copy, args=(server, inside), daemon=True).start()
                    copy(inside, server)

    class Doors(socketserver.ThreadingTCPServer):
        daemon_threads = True

    with Doors(("127.0.0.1", 0), Door) as doors:
        threading.Thread(target=doors.serve_forever, daemon=True).start()
        yield doors.server_address[1], authority
        doors.shutdown()


@pytest.mark.parametrize(
    ("mode", "with_ca", "host", "works"),
    [
        ("require", False, "localhost", True),
        ("verify-ca", True, "127.0.0.1", True),
        ("verify-full", True, "localhost", True),
        ("verify-ca", False, "localhost", False),
        ("verify-full", True, "127.0.0.1", False),
    ],
)
def test_encrypted_connections(source, tls, mode, with_ca, host, works):
    port, authority = tls
    ca = str(authority) if with_ca else None
    server = replace(source.endpoint, host=host, port=port, sslmode=mode, ssl_ca=ca)
    if works:
        with server.connect() as conn:
            assert conn.query("select 1 from dual") == [(1,)]
    else:
        with pytest.raises(OracleFailed, match="(?i)certificate|name"), server.connect():
            pass


def test_encrypted_exports(tmp_path, source, scratch, small):
    source.run("insert into b (id) values (4711)", schema=small)
    source.run("update a set pad = 'Zebra-crossing-4711'", schema=small)
    key = tmp_path / "secret.key"
    recipients = {"recipients": [generate_key(key)]}
    more = {"compress": 0, "include_globals": True, "encryption": recipients}
    keyring.clear()
    blind = make_config(
        tmp_path, source, scratch, small, backup=more, restore_test={"enabled": False}
    )
    run = run_backup(blind)
    assert run.ok and "secret key" in verify_run(run)["not_read"], run.data["errors"]
    assert files_with(tmp_path / "backups", b"Zebra-crossing-4711") == []
    assert files_with(tmp_path / "backups", b"-- Accounts") == []

    more["encryption"] = {**recipients, "identity_file": str(key)}
    cfg = make_config(tmp_path, source, scratch, small, backup=more)
    event = do_restore_test(cfg)
    assert event.ok, event.text()
    result = verify_run(run)
    assert result["ok"] and "not_read" not in result
