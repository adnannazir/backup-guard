"""MySQL and MariaDB end to end, against two real servers (see mysql_servers.py)."""

from __future__ import annotations

import gzip
import json
import os
import re
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
import yaml

from backup_guard import mysql, secrets
from backup_guard.backup import run_backup
from backup_guard.config import Config
from backup_guard.manifest import sha256_file
from backup_guard.mysqltools import find_program, program_version, quote
from backup_guard.restore_test import RestoreTestError, run_restore_test
from backup_guard.verify import verify_run

from . import mysql_servers
from .mysql_servers import count_to
from .test_integration import checks_of, dump_of, invoke, write_config
from .test_remote import config as bucket_config
from .test_remote import keys, needs_s3, remote  # noqa: F401

pytestmark = pytest.mark.mysql

OBJECTS = "columns, indexes, views, code"


@pytest.fixture(scope="session")
def _mysql():
    source = mysql_servers.Server(mysql_servers.SOURCE)
    # As on many real servers. The scratch server is started with --skip-log-bin instead.
    source.run("set global log_bin_trust_function_creators = 1")
    return source, mysql_servers.Server(mysql_servers.SCRATCH)


@pytest.fixture
def source(_mysql):
    return _mysql[0]


@pytest.fixture
def scratch(_mysql):
    return _mysql[1]


@pytest.fixture
def names(source, scratch, worker_id):
    """Gives names that no other test uses, and drops those databases and users afterwards."""
    given = []

    def name(text: str) -> str:
        given.append(f"{text}_{worker_id}_{os.urandom(3).hex()}")
        return given[-1]

    yield name
    for server in (source, scratch):
        server.drop(*(n for n in given))
        for user, host in server.run("select user, host from mysql.user"):
            if user in given:  # a role of MariaDB has no host
                what = "user" if host else "role"
                server.run(f"drop {what} {quote(user)}" + (f"@{quote(host)}" if host else ""))


@pytest.fixture
def shop(source, names):
    """A small database with a bit of everything that a dump can hold."""
    db, other = names("shop"), names("other")
    source.run(
        f"create database {other}",
        f"create table {other}.people (id int primary key)",
        f"create database {db} character set latin1 collate latin1_swedish_ci",
    )
    source.run(
        "create table customers (id int auto_increment primary key, name varchar(60) not null"
        " unique, country char(2) default 'PK')",
        f"insert into customers (name) select concat('c', n) from {count_to(900)} g",
        "create table `Order Lines` (id int auto_increment primary key, customer_id int,"
        " qty int, note text character set utf8mb4, twice int generated always as (qty * 2) stored,"
        " constraint positive check (qty > 0),"
        " foreign key (customer_id) references customers (id))",
        r"insert into `Order Lines` (customer_id, qty, note) select id, id % 7 + 1,"
        r" concat('it''s ),(', char(10), '\\ \"q\" ;', id, ' ذخیره 😀') from customers",
        r"create table `odd``),(name` (`a``b` int, `v),(` varchar(20))",
        r"insert into `odd``),(name` values (1, '),('), (2, null), (3, 'x\'),(\'')",
        "create table empty_one (id int)",
        "create table kinds (id int primary key, b blob, vb varbinary(9), j json, f double,"
        " n decimal(30, 10), d datetime(6), ts timestamp null, y year, bt bit(5), t text,"
        " e enum('a', 'b'))",
        "insert into kinds values (1, unhex('00ff270a5c2c281a0d'), unhex('0027'),"
        " '{\"a\": \"),(\"}', 0.1, 12345678901234567890.0123456789, '2026-12-25 10:11:12.131415',"
        " '2026-06-01 00:00:00', 2026, b'10101', repeat('long ', 9000), 'b'),"
        " (2, null, null, null, null, null, null, null, null, null, null, null)",
        "create table myisam_one (id int primary key) engine = myisam",
        "insert into myisam_one values (1), (2), (3)",
        "create table parts (id int, v int) partition by hash (id) partitions 4",
        "insert into parts select id, 1 from customers",
        "create view names as select id, name from customers",
        "create view on_names as select id from names where id < 10",
        f"create view elsewhere as select id from {other}.people",
        "create view on_elsewhere as select id from elsewhere",
        "create trigger tidy before insert on customers for each row begin"
        " set new.name = trim(new.name); end",
        "create procedure code() begin\n select 1 as ');';\n"
        "CREATE TEMPORARY TABLE `zz` (a int);\nINSERT INTO `zz` VALUES (1),(2);\nend",
        "create function twice(a int) returns int return a * 2",
        "create event nightly on schedule every 1 day do delete from empty_one",
        database=db,
    )
    if source.mariadb:
        source.run(
            "create sequence numbers start with 5",
            "create table history (id int primary key, v int) with system versioning",
            "insert into history values (1, 1)",
            "update history set v = 2",
            database=db,
        )
    return db


def make_config(tmp_path, server, target, databases, **extra) -> Config:
    os.environ["MY_SOURCE_PW"] = server.endpoint.password
    data = {
        "source": {
            "engine": server.engine,
            "host": server.endpoint.host,
            "port": server.endpoint.port,
            "user": server.endpoint.user,
            "password_env": "MY_SOURCE_PW",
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


def copies(server, database) -> list[str]:
    """What restore tests of this database have left behind."""
    return [d for d in server.databases() if d.startswith(f"backup_guard_rt_{database[:20]}")]


def good_backup(cfg):
    run = run_backup(cfg)
    assert run.ok, run.data["errors"]
    assert verify_run(run)["ok"]
    return run


def proven(cfg, run=None):
    result = run_restore_test(cfg, run or good_backup(cfg))
    assert result["ok"], result
    return result


def failed_backup(cfg) -> str:
    run = run_backup(cfg)
    assert run.status == "failed"
    return " ".join(run.data["errors"])


# ----------------------------------------------------------------------------- the good case


def test_backup_verify_restore(tmp_path, source, scratch, shop):
    checks = [
        {"name": "view", "database": shop, "sql": "select count(*) = 900 from names"},
        {"name": "code", "database": shop, "sql": "select twice(4) = 8"},
    ]
    cfg = make_config(tmp_path, source, scratch, shop, restore_test={"checks": checks})
    run = good_backup(cfg)
    dump = dump_of(run, shop)
    assert run.data["engine"] == source.engine
    assert dump["table_rows"]["Order Lines"] == 900
    assert dump["table_rows"]["odd`),(name"] == 3
    assert dump["table_rows"]["empty_one"] == 0
    assert set(dump["exact_counts"]) == set(dump["table_rows"])
    assert dump["objects"]["views"] == 4 and dump["objects"]["events"] == 1
    assert dump["objects"]["triggers"] == 1 and dump["objects"]["functions and procedures"] == 2
    assert dump["objects"]["sequences"] == (1 if source.mariadb else 0)
    assert dump["settings"] == {"charset": "latin1", "collation": "latin1_swedish_ci"}
    assert dump["not_transactional"] == ["myisam_one"]

    found = checks_of(proven(cfg, run), shop)
    assert f"{dump['tables']} exact match" in found["row counts"]["detail"]
    # Two views need a database that the scratch server does not have.
    assert "2 view(s) not tested" in found[source.engine]["detail"]
    assert found["view"]["ok"] and found["code"]["ok"] and found[OBJECTS]["ok"]
    assert not copies(scratch, shop)


def test_every_value_survives(tmp_path, source, scratch, shop, names):
    path = write_config(tmp_path, make_config(tmp_path, source, scratch, shop))
    invoke(path, "backup")
    copy = names("copy")
    source.run("set global event_scheduler = off")
    # Into the same server, where everything that the views need exists.
    output = invoke(path, "restore", "-d", shop, "--to", source.dsn, "--as", copy)
    assert "exact match" in output and OBJECTS in output
    original, restored = source.contents(shop), source.contents(copy)
    assert restored == original and len(original["kinds"]) == 2
    assert source.run("select count(*) from names", database=copy) == [(900,)]
    # The view of the copy reads the copy, not the original.
    source.run("delete from `Order Lines`", "delete from customers", database=copy)
    assert source.run("select count(*) from names", database=copy)[0][0] == 0
    assert source.run("select count(*) from names", database=shop)[0][0] == 900


def test_events_do_not_run_in_copies(tmp_path, source, scratch, shop, names):
    path = write_config(tmp_path, make_config(tmp_path, source, scratch, shop))
    invoke(path, "backup")
    copy = names("copy")
    output = invoke(path, "restore", "-d", shop, "--to", source.dsn, "--as", copy)
    assert "switched off in this copy: 1 event(s)" in output
    look = "select status from information_schema.events where event_schema = "
    assert source.run(f"{look}'{copy}'") == [("DISABLED",)]
    assert source.run(f"{look}'{shop}'") == [("ENABLED",)]


@pytest.mark.parametrize("level", [0, 1, 9])
@pytest.mark.usefixtures("plain_files")
def test_compression_levels(tmp_path, source, scratch, shop, level):
    cfg = make_config(tmp_path, source, scratch, shop, backup={"compress": level})
    run = good_backup(cfg)
    assert dump_of(run, shop)["name"] == f"{shop}.sql" + (".gz" if level else "")
    proven(cfg, run)


@pytest.mark.usefixtures("plain_files")
def test_restore_by_hand(tmp_path, source, scratch, shop, names):
    """The files are plain SQL: gunzip and the client are enough."""
    run = good_backup(make_config(tmp_path, source, scratch, shop))
    copy = names("byhand")
    source.run(f"create database {copy}")
    sql = gzip.decompress((run.path / dump_of(run, shop)["name"]).read_bytes())
    options = tmp_path / "options"
    options.write_text(source.endpoint.options())
    client = ["mariadb" if source.mariadb else "mysql", f"--defaults-file={options}", copy]
    if not source.mariadb:  # MariaDB's views name their database, so they still read the original
        subprocess.run(client, input=sql, check=True)
        assert source.contents(copy) == source.contents(shop)
    again = subprocess.run([*client[:-1], shop], input=sql, capture_output=True, check=False)
    assert again.returncode != 0 and b"already exists" in again.stderr  # nothing is replaced


def misreads_names(source) -> bool:
    if source.mariadb or source.number >= (8, 0):
        return False
    return program_version(find_program("dump", False), False) >= (8, 0)


def test_names_that_new_programs_cannot_pass_on(tmp_path, source, scratch, names):
    if not misreads_names(source):
        pytest.skip("these programs fit the server")
    db = names("odd")
    source.run(f"create database {db}", f"create table {db}.`größe` (id int)")
    cfg = make_config(tmp_path, source, scratch, db)
    assert "use those of MySQL 5.7" in failed_backup(cfg)
    assert "use those of MySQL 5.7" in invoke(write_config(tmp_path, cfg), "doctor", code=1)
    source.run(f"drop table {db}.`größe`", f"create table {db}.t (`größe` int) comment 'größe'")
    source.run(f"insert into {db}.t values (5)")
    copy = names("copy")
    invoke(write_config(tmp_path, cfg), "backup")
    invoke(tmp_path / "backup-guard.yml", "restore", "-d", db, "--to", source.dsn, "--as", copy)
    shown = [source.run(f"show create table {name}.t")[0][1] for name in (db, copy)]
    assert shown[0] == shown[1] and "größe" in shown[1]


def test_all_databases_and_odd_names(tmp_path, source, scratch, names):
    odd = "Uni `name" if misreads_names(source) else "Ünï `name"
    wanted = [names(n) for n in ("a/b", "a_b", odd, "-dash", "with.dot", "per%cent")]
    for number, name in enumerate(wanted):
        source.run(
            f"create database {quote(name)}",
            f"create table {quote(name)}.t (id int auto_increment primary key)",
            f"insert into {quote(name)}.t values {', '.join(['()'] * (number + 5))}",
            f"create view {quote(name)}.v as select id from {quote(name)}.t",
        )
    cfg = make_config(tmp_path, source, scratch, wanted[0], more=wanted[1:])
    result = proven(cfg)
    assert [d["database"] for d in result["databases"]] == wanted
    assert all("not tested" not in c["detail"] for d in result["databases"] for c in d["checks"])

    cfg.source.databases = "all"
    from backup_guard.engine import engine_for

    engine = engine_for(source.engine)
    listed = engine.databases(engine.source(cfg.source), [wanted[0]])
    assert set(wanted[1:]) <= set(listed)
    assert not {wanted[0], "mysql", "sys", "information_schema", "performance_schema"} & set(listed)


def test_writing_goes_on_during_the_backup(tmp_path, source, scratch, names):
    """The dump is one moment in time, although rows come and go all the while."""
    db = names("busy")
    source.run(
        f"create database {db}",
        f"create table {db}.a (id int auto_increment primary key, pad char(200) default 'x')",
        f"create table {db}.b (id int primary key)",
    )
    source.run(
        f"insert into a (pad) select 'x' from {count_to(300)} a join {count_to(300)} b",
        "insert into b select id from a",
        database=db,
    )
    stop = threading.Event()

    def write():
        with source.connect(db) as conn:
            while not stop.is_set():
                with conn.cursor() as cursor:
                    cursor.execute("begin")
                    cursor.execute("insert into a (pad) values ('new')")
                    cursor.execute("insert into b values (last_insert_id())")
                    cursor.execute("commit")

    writer = threading.Thread(target=write)
    writer.start()
    try:
        check = {
            "name": "both tables are from the same moment",
            "database": db,
            "sql": "select (select count(*) from a) = (select count(*) from b)",
        }
        cfg = make_config(tmp_path, source, scratch, db, restore_test={"checks": [check]})
        run = good_backup(cfg)
    finally:
        stop.set()
        writer.join()
    rows = dump_of(run, db)["table_rows"]
    assert rows["a"] == rows["b"] < source.run(f"select count(*) from {db}.a")[0][0]
    proven(cfg, run)


# ----------------------------------------------------------------------------- secrets


def test_no_password_in_command_lines_files_or_environment(
    tmp_path, source, scratch, shop, monkeypatch
):
    seen = []
    real = subprocess.Popen

    def spy(cmd, **kwargs):
        seen.append((" ".join(map(str, cmd)), kwargs.get("env") or dict(os.environ)))
        return real(cmd, **kwargs)

    monkeypatch.setenv("MYSQL_PWD", source.endpoint.password)
    monkeypatch.setattr("backup_guard.mysqltools.subprocess.Popen", spy)
    cfg = make_config(tmp_path, source, scratch, shop)
    secrets.register_env("MY_SOURCE_PW")  # as load_config() does
    proven(cfg)
    passwords = {source.endpoint.password, scratch.endpoint.password}
    assert {"dump", "client"} == {"dump" if "dump" in c.split()[0] else "client" for c, _ in seen}
    for command, env in seen:
        assert not any(p in command or p in env.values() for p in passwords)
    for file in (tmp_path / "backups").rglob("*.json"):
        assert not any(p in file.read_text() for p in passwords)


def test_files_are_private(tmp_path, source, scratch, shop):
    run = good_backup(make_config(tmp_path, source, scratch, shop))
    assert {stat.S_IMODE(p.stat().st_mode) for p in run.path.iterdir()} == {0o600}


@pytest.mark.usefixtures("plain_files")
def test_commands_inside_a_dump_are_not_carried_out(tmp_path, source, scratch, shop):
    r"""The client knows \! to start a program. A dump that was tampered with must not use it."""
    cfg = make_config(tmp_path, source, scratch, shop)
    run = good_backup(cfg)
    entry = dump_of(run, shop)
    path, mark = run.path / entry["name"], tmp_path / "owned"
    sql = gzip.decompress(path.read_bytes())
    path.write_bytes(gzip.compress(f"\\! touch {mark}\nsystem touch {mark}\n".encode() + sql))
    entry.update(size=path.stat().st_size, sha256=sha256_file(path))
    result = run_restore_test(cfg, run)
    assert not result["ok"] and not mark.exists()


# ----------------------------------------------------------------------------- finding faults


def test_restore_test_catches_what_is_missing(tmp_path, source, scratch, shop):
    impossible = {"name": "impossible", "database": shop, "sql": "select 1 = 2"}
    broken = {"name": "broken", "database": shop, "sql": "select nothing from nowhere"}
    cfg = make_config(
        tmp_path, source, scratch, shop, restore_test={"checks": [impossible, broken]}
    )
    run = good_backup(cfg)
    dump = dump_of(run, shop)
    dump["table_rows"]["customers"] = 901
    dump["table_rows"]["gone"] = 1
    dump["objects"]["triggers"] += 1
    found = checks_of(run_restore_test(cfg, run), shop)
    assert "1 missing: gone" in found["tables"]["detail"]
    assert "customers: 900 rows, backup had exactly 901" in found["row counts"]["detail"]
    assert "1 triggers instead of 2" in found[OBJECTS]["detail"]
    assert not found["impossible"]["ok"] and "nowhere" in found["broken"]["detail"]


@pytest.mark.usefixtures("plain_files")
def test_damaged_files_are_detected(tmp_path, source, scratch, shop):
    cfg = make_config(tmp_path, source, scratch, shop)
    run = good_backup(cfg)
    entry = dump_of(run, shop)
    path = run.path / entry["name"]
    whole = path.read_bytes()

    def problems(content: bytes) -> str:
        path.write_bytes(content)  # as if it had been written like this
        entry.update(size=path.stat().st_size, sha256=sha256_file(path))
        return " ".join(verify_run(run)["problems"])

    assert problems(whole) == ""
    assert "cannot be unpacked" in problems(whole[: len(whole) // 2])
    assert "cannot be unpacked" in problems(whole[:500] + bytes(40) + whole[540:])
    sql = gzip.decompress(whole)
    assert "is not complete" in problems(gzip.compress(sql[: len(sql) // 2]))
    # Half a file must not pass a restore test either.
    assert not run_restore_test(cfg, run)["ok"]


@pytest.mark.usefixtures("plain_files")
def test_missing_database_fails_the_run_but_not_the_others(tmp_path, source, scratch, shop):
    cfg = make_config(tmp_path, source, scratch, "does_not_exist", more=[shop])
    assert "Unknown database" in failed_backup(cfg)
    names = {p.name for p in (tmp_path / "backups").glob("2*/*")}
    assert names == {"manifest.json", f"{shop}.sql.gz"}


def test_the_source_is_refused_as_scratch_server(tmp_path, source, scratch, shop):
    cfg = make_config(tmp_path, source, source, shop)
    run = good_backup(cfg)
    cfg.restore_test.target = source.dsn.replace("127.0.0.1", "localhost")
    with pytest.raises(RestoreTestError, match="is the server being backed up"):
        run_restore_test(cfg, run)
    cfg.restore_test.allow_same_server = True
    proven(cfg, run)


def test_the_wrong_engine_is_noticed(tmp_path, source, scratch, shop):
    cfg = make_config(tmp_path, source, scratch, shop)
    cfg.source.engine = "mysql" if source.mariadb else "mariadb"
    path = write_config(tmp_path, cfg)
    assert f"source.engine has to be {source.engine}" in invoke(path, "backup", code=1)


def test_copy_is_dropped_even_when_the_test_breaks(tmp_path, source, scratch, shop, monkeypatch):
    cfg = make_config(tmp_path, source, scratch, shop)
    run = good_backup(cfg)

    def broken(*_args):
        raise RuntimeError("surprise")

    monkeypatch.setattr("backup_guard.restore_test.row_check", broken)
    result = run_restore_test(cfg, run)
    assert "surprise" in checks_of(result, shop)["restore"]["detail"]
    assert not copies(scratch, shop)


def test_a_dump_with_fewer_rows_than_the_server_fails(tmp_path, source, scratch, shop, monkeypatch):
    monkeypatch.setattr("backup_guard.mysqldump.count_rows", lambda values: 0)
    errors = failed_backup(make_config(tmp_path, source, scratch, shop))
    assert re.search(
        r"the dump has 0 rows of (customers|Order Lines|parts), the server 900", errors
    )


# ----------------------------------------------------------------------------- rights


def has_roles(server) -> bool:
    return server.mariadb or server.number >= (8, 0)


def test_a_user_who_cannot_see_everything_gets_an_error(tmp_path, source, scratch, shop, names):
    user = names("few")
    source.run(
        f"create user {user}@'%' identified by 'limited-password-1'",
        f"grant select, show view on {shop}.* to {user}@'%'",
    )
    cfg = make_config(tmp_path, source, scratch, shop, source={"user": user})
    os.environ["MY_SOURCE_PW"] = "limited-password-1"
    errors = failed_backup(cfg)
    assert "no right to EVENT, TRIGGER, SELECT ON *.*" in errors
    source.run(f"grant event, trigger on {shop}.* to {user}@'%'")
    assert "to see functions and procedures" in failed_backup(cfg)
    # What the README recommends is enough.
    source.run(f"grant select, show view, trigger, event on *.* to {user}@'%'")
    proven(cfg)


def test_rights_that_come_from_a_role(tmp_path, source, scratch, shop, names):
    if not has_roles(source):
        pytest.skip("this server has no roles")
    user, role = names("person"), names("role")
    target = user if source.mariadb else f"{user}@'%'"
    source.run(
        f"create role {role}",
        f"grant select, show view, trigger, event on *.* to {role}",
        f"create user {user}@'%' identified by 'limited-password-1'",
        f"grant {role} to {user}@'%'",
        f"set default role {role} for {user}@'%'"
        if source.mariadb
        else f"alter user {target} default role {role}",
    )
    cfg = make_config(tmp_path, source, scratch, shop, source={"user": user})
    os.environ["MY_SOURCE_PW"] = "limited-password-1"
    try:
        proven(cfg)
    finally:
        source.run(f"drop role {role}")


@pytest.mark.parametrize("moment", ["show create user", "show grants for"])
def test_account_dropped_while_they_are_read(source, names, monkeypatch, moment):
    """That happens on a live server, and must not spoil the backup."""
    if "create" in moment and not source.mariadb and source.number < (5, 7):
        pytest.skip("this server cannot show how an account was created")
    leaving, staying = names("gone"), names("here")
    source.run(f"create user {leaving}@'%'", f"create user {staying}@'%'")
    real = mysql.query

    def query(conn, sql, *args):
        if sql.startswith(f"{moment} `{leaving}`") and leaving in accounts():
            source.run(f"drop user {leaving}@'%'")
        return real(conn, sql, *args)

    def accounts():
        return {user for user, _ in source.run("select user, host from mysql.user")}

    monkeypatch.setattr(mysql, "query", query)
    with source.connect() as conn:
        statements = "\n".join(mysql.all_accounts(conn, source.mariadb, True))
    assert leaving not in accounts() and leaving not in statements
    assert statements.count(staying) == 2  # the account and its rights


@pytest.mark.parametrize("passwords", [True, False])
@pytest.mark.usefixtures("plain_files")
def test_accounts_can_be_restored(tmp_path, source, scratch, shop, names, passwords):
    user, role = names("clerk"), names("staff")
    password = mysql_servers.USER_PASSWORD
    source.run(
        "create user {}@'%' identified by '{}'".format(user, password.replace("\\", "\\\\")),
        f"grant insert on {shop}.customers to {user}@'%'",
        f"grant select on {shop}.* to {user}@'%' with grant option",
    )
    if has_roles(source):
        source.run(
            f"revoke select on {shop}.* from {user}@'%'",
            f"create role {role}",
            f"grant select on {shop}.* to {role}",
            f"grant {role} to {user}@'%'",
            f"set default role {role} for {user}@'%'"
            if source.mariadb
            else f"alter user {user}@'%' default role {role}",
        )
    settings = {"include_globals": True, "include_role_passwords": passwords}
    run = good_backup(make_config(tmp_path, source, scratch, shop, backup=settings))
    accounts = (run.path / "globals.sql").read_text()
    mine = [ln for ln in accounts.splitlines() if user in ln or role in ln]
    assert len(mine) >= (5 if has_roles(source) else 4)
    scratch.run(f"create database {shop}", f"create table {shop}.customers (id int)")
    scratch.run(*(ln.rstrip(";") for ln in mine))
    from dataclasses import replace

    login = replace(scratch.endpoint, user=user, password=password)
    from backup_guard.mysqltools import query

    try:
        if passwords:
            with login.connect() as conn:
                assert query(conn, f"select count(*) from {shop}.customers") == [(0,)]
                if has_roles(source):
                    assert role in query(conn, "select current_role()")[0][0]
        else:
            unknown = accounts.replace("'*" + 40 * "0" + "'", "")
            assert not re.search(r"AS 0x|AS '|PASSWORD '\*|USING '", unknown)
            with pytest.raises(Exception, match="locked|denied"), login.connect():
                pass
    finally:
        for server in (source, scratch) if has_roles(source) else ():
            server.run(f"drop role {role}")


# ----------------------------------------------------------------------------- limits and locks


@pytest.mark.server_settings
def test_application_timeouts_do_not_cut_a_backup_short(tmp_path, source, scratch, shop):
    variable, value = (
        ("max_statement_time", "0.001") if source.mariadb else ("max_execution_time", "1")
    )
    if not source.mariadb and source.number < (5, 7):
        pytest.skip("this server has no such limit")
    source.run(
        "create table many (id int auto_increment primary key, pad char(200) default 'x')",
        "insert into many (pad) select 'x' from customers a join customers b limit 200000",
        database=shop,
    )
    before = source.run(f"select @@global.{variable}")[0][0]
    source.run(f"set global {variable} = {value}")
    try:
        run = run_backup(make_config(tmp_path, source, scratch, shop))
    finally:
        with source.connect() as conn, conn.cursor() as cursor:
            cursor.execute(f"set global {variable} = {before}")
    if not source.mariadb and program_version(find_program("dump", False), False) < (8, 4):
        # mysqldump 8.0 cannot lift the limit, but it must say so.
        assert not run.ok and "maximum statement execution time" in run.data["errors"][0]
        return
    assert run.ok, run.data["errors"]
    assert dump_of(run, shop)["table_rows"]["many"] == 200000


def test_a_locked_table_gives_a_clear_error(tmp_path, source, scratch, shop):
    cfg = make_config(tmp_path, source, scratch, shop, backup={"lock_timeout": "1s"})
    with source.connect(shop) as conn, conn.cursor() as cursor:
        cursor.execute("lock tables customers write")
        started = time.monotonic()
        errors = failed_backup(cfg)
        assert time.monotonic() - started < 20
    assert "Lock wait timeout exceeded" in errors


def test_a_hanging_dump_is_stopped(tmp_path, source, scratch, shop, monkeypatch):
    fake = tmp_path / "bin" / ("mariadb-dump" if source.mariadb else "mysqldump")
    fake.parent.mkdir()
    version = "99.9.9-MariaDB" if source.mariadb else "Ver 99.9.9 "
    fake.write_text(
        f'#!/bin/sh\n[ "$1" = --version ] && echo "{version}" && exit\necho $$ > {tmp_path}/pid\n'
        "exec sleep 60\n"
    )
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake.parent}:{os.environ['PATH']}")
    errors = failed_backup(make_config(tmp_path, source, scratch, shop, backup={"timeout": "1s"}))
    assert "was stopped after 1 seconds" in errors
    assert not Path(f"/proc/{(tmp_path / 'pid').read_text().strip()}").exists()


def change_schema_during(source, db, monkeypatch, *statements, wait=60.0):
    """Run statements in another connection just before the dump. Returns their thread.

    The wait is long because another test may hold the lock of block_ddl, which stops every
    schema change on the server.
    """
    from backup_guard.mysql import MySQL

    threads = []
    real = MySQL._write_dump

    def slow(self, *args):
        thread = threading.Thread(target=lambda: source.run(*statements, database=db))
        thread.start()
        threads.append(thread)
        thread.join(wait)
        return real(self, *args)

    monkeypatch.setattr(MySQL, "_write_dump", slow)
    return threads


def test_a_schema_change_during_the_dump_is_noticed(tmp_path, source, scratch, shop, monkeypatch):
    threads = change_schema_during(
        source, shop, monkeypatch, "create table surprise (id int primary key)"
    )
    errors = failed_backup(make_config(tmp_path, source, scratch, shop))
    assert "during the dump" in errors and not threads[0].is_alive()


def test_schema_changes_can_be_made_to_wait(tmp_path, source, scratch, shop, monkeypatch):
    if not source.mariadb and source.number < (8, 0):
        cfg = make_config(tmp_path, source, scratch, shop, backup={"block_ddl": True})
        assert "needs MySQL 8.0" in failed_backup(cfg)
        assert "needs MySQL 8.0" in invoke(write_config(tmp_path, cfg), "doctor", code=1)
        return
    if (
        source.mariadb
        and source.run(
            "select count(*) from information_schema.processlist where info like 'backup stage%'"
        )[0][0]
    ):
        pytest.skip("another test holds the backup lock")
    threads = change_schema_during(
        source, shop, monkeypatch, "alter table customers add column extra int", wait=1.5
    )
    cfg = make_config(tmp_path, source, scratch, shop, backup={"block_ddl": True})
    run = good_backup(cfg)
    threads[0].join(20)
    assert not threads[0].is_alive()  # it was done afterwards
    assert source.run("select count(extra) from customers", database=shop)[0][0] == 0
    monkeypatch.undo()
    proven(cfg, run)


def test_an_old_server_cannot_be_copied(tmp_path, source, scratch, shop):
    if source.mariadb or source.number >= (8, 0):
        pytest.skip("this server can be copied")
    cfg = make_config(tmp_path, source, scratch, shop, physical={})
    path = tmp_path / "backup-guard.yml"
    path.write_text(yaml.safe_dump(cfg.model_dump(mode="json", exclude_defaults=True)))
    for command in (("doctor",), ("backup", "--type", "physical")):
        output = " ".join(invoke(path, *command, code=1).split())
        assert "need MySQL 8.0.17 or newer" in output and "use dumps" in output
    invoke(path, "backup", "--type", "logical")


# ----------------------------------------------------------------------------- options


def test_ignored_tables_are_not_missed(tmp_path, source, scratch, shop):
    args = ["--ignore-table=customers", f"--ignore-table={shop}.parts", "--skip-events"]
    cfg = make_config(tmp_path, source, scratch, shop, backup={"mysqldump_args": args})
    run = good_backup(cfg)
    dump = dump_of(run, shop)
    assert dump["excluded_tables"] == ["customers", "parts"]
    assert "customers" not in dump["table_rows"] and "objects" not in dump


def test_skipped_code_is_not_missed(tmp_path, source, scratch, shop):
    args = ["--skip-events", "--skip-routines", "--skip-triggers"]
    cfg = make_config(tmp_path, source, scratch, shop, backup={"mysqldump_args": args})
    run = good_backup(cfg)
    objects = dump_of(run, shop)["objects"]
    assert not {"events", "triggers", "functions and procedures"} & set(objects)
    proven(cfg, run)


def test_encrypted_connection(tmp_path, source, scratch, shop):
    if source.run("show variables like 'have_ssl'") in ([("have_ssl", "DISABLED")],):
        pytest.skip("this server has no certificate")
    dsn = f"{scratch.dsn} sslmode=require"
    cfg = make_config(
        tmp_path, source, scratch, shop, source={"sslmode": "require"}, restore_test={"target": dsn}
    )
    proven(cfg)
    cfg.source.sslmode = "verify-full"
    path = write_config(tmp_path, cfg)
    assert "certificate" in invoke(path, "backup", code=1).lower()


# ----------------------------------------------------------------------------- the command line


def test_restore_makes_something_new(tmp_path, source, scratch, shop, names):
    cfg = make_config(tmp_path, source, scratch, shop)
    path = write_config(tmp_path, cfg)
    invoke(path, "backup")
    copy = names("copy")
    base = ["restore", "-d", shop, "--to", source.dsn]
    output = invoke(path, *base, code=1)  # the original is still there
    assert "already exists" in output and "nothing was changed" in output
    assert "for PostgreSQL only" in invoke(path, *base, "--as", copy, "--jobs", "2", code=1)
    assert copy not in source.databases()

    run_folder = str(next((tmp_path / "backups").glob("2*")))
    folder = ["restore", "--from", run_folder, "-d", shop, "--as", copy]
    nowhere = tmp_path / "no-config-needed.yml"
    output = invoke(nowhere, *folder, "--to", scratch.dsn, "--no-owner", code=1)
    assert "other" in output and "was left as it is" in output  # the views on another database
    assert len(scratch.contents(copy)["customers"]) == 900


def test_cli_full_cycle(tmp_path, source, scratch, shop):
    cfg = make_config(
        tmp_path,
        source,
        scratch,
        shop,
        schedule={"report_path": str(tmp_path / "report" / "index.html")},
        metrics={"textfile": str(tmp_path / "backup-guard.prom")},
    )
    path = write_config(tmp_path, cfg)
    assert "restored and checked" in invoke(path, "run")
    page = (tmp_path / "report" / "index.html").read_text()
    assert "✓ Healthy" in page and f"{'MariaDB' if source.mariadb else 'MySQL'} backups" in page
    metrics = (tmp_path / "backup-guard.prom").read_text()
    assert f'database="{shop}"' in metrics and f'engine="{source.engine}"' in metrics
    assert json.loads(invoke(path, "status", "--json"))["ok"] is True
    assert "verified 1 backup(s): ok" in invoke(path, "verify", "--all")


@needs_s3
def test_encrypted_offsite_copy(tmp_path, source, scratch, shop, names, remote, keys):  # noqa: F811
    public, secret = keys
    encryption = {"recipients": [public], "identity_file": str(secret)}
    settings = {**remote, "encryption": encryption, "restore_test_every": "1d"}
    bucket_config(tmp_path / "unused", settings)  # makes the bucket
    cfg = make_config(tmp_path, source, scratch, shop, remote=settings)
    path = write_config(tmp_path, cfg)
    output = invoke(path, "run")
    assert (
        "copied off-site" in output and "off-site copy" in output and "fetched, restored" in output
    )
    invoke(path, "fetch", "-o", str(tmp_path / "back"), "--identity", str(secret))
    folder = next((tmp_path / "back").glob("2*"))
    copy = names("fromafar")
    invoke(path, "restore", "--from", str(folder), "-d", shop, "--to", source.dsn, "--as", copy)
    assert source.contents(copy) == source.contents(shop)


def test_doctor(tmp_path, source, scratch, shop):
    source.run("drop table myisam_one", database=shop)
    path = write_config(tmp_path, make_config(tmp_path, source, scratch, shop))
    output = invoke(path, "doctor", code=1)
    assert output.count("✗") == 1 and "✗ alert channels: none configured" in output, output
    source.run("create table odd (id int, size float) engine = myisam", database=shop)
    output = invoke(path, "doctor", code=1)
    assert "are not InnoDB, for example odd" in output
    assert "✓ 1 FLOAT column(s)" in output and "odd.size" in output
    path = write_config(tmp_path, make_config(tmp_path, source, source, shop))
    assert "is the server being backed up" in invoke(path, "doctor", code=1)


def test_killed_backup_leaves_no_client_running(tmp_path, source, scratch, shop):
    fake = tmp_path / "bin" / ("mariadb-dump" if source.mariadb else "mysqldump")
    fake.parent.mkdir()
    version = "99.9.9-MariaDB" if source.mariadb else "Ver 99.9.9 "
    fake.write_text(
        f'#!/bin/sh\n[ "$1" = --version ] && echo "{version}" && exit\necho $$ > {tmp_path}/pid\n'
        "exec sleep 60\n"
    )
    fake.chmod(0o755)
    path = write_config(tmp_path, make_config(tmp_path, source, scratch, shop))
    env = {**os.environ, "PATH": f"{fake.parent}:{os.environ['PATH']}"}
    code = "from backup_guard.cli import main; main()"
    proc = subprocess.Popen([sys.executable, "-c", code, "-c", str(path), "backup"], env=env)
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline and not (tmp_path / "pid").exists():
        time.sleep(0.1)
    time.sleep(0.3)
    proc.terminate()
    assert proc.wait(timeout=20) == 143
    assert not Path(f"/proc/{(tmp_path / 'pid').read_text().strip()}").exists()
    assert list((tmp_path / "backups").glob("*.partial")) == []


def test_config_survives_a_round_trip(tmp_path, source, scratch, shop):
    cfg = make_config(tmp_path, source, scratch, shop)
    text = write_config(tmp_path, cfg).read_text()
    assert Config.model_validate(yaml.safe_load(text)) == cfg
