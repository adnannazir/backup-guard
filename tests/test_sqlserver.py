"""SQL Server end to end, against two real servers (see sqlserver_servers.py)."""

from __future__ import annotations

import os
import shutil
import stat
import threading
import time
from dataclasses import replace

import pytest

from backup_guard import sqlserver
from backup_guard.backup import run_backup
from backup_guard.config import Config
from backup_guard.crypto import open_file
from backup_guard.engine import engine_for
from backup_guard.manifest import Run, sha256_file
from backup_guard.restore_test import RestoreTestError, run_restore_test
from backup_guard.sqlservertools import ServerFailed
from backup_guard.verify import verify_run

from . import sqlserver_servers
from .conftest import files_with
from .test_integration import checks_of, dump_of, invoke, write_config

pytestmark = pytest.mark.sqlserver

OBJECTS = "indexes, constraints, views, code"
RESTORE = "RESTORE DATABASE"


@pytest.fixture(scope="session")
def _sqlserver():
    return (
        sqlserver_servers.Server(sqlserver_servers.SOURCE),
        sqlserver_servers.Server(sqlserver_servers.SCRATCH),
    )


@pytest.fixture(scope="session")
def source(_sqlserver):
    return _sqlserver[0]


@pytest.fixture(scope="session")
def scratch(_sqlserver):
    return _sqlserver[1]


@pytest.fixture(autouse=True)
def _password(source, monkeypatch):
    monkeypatch.setenv("MSSQL_SOURCE_PW", source.endpoint.password)


def unique(text: str) -> str:
    return f"{text}_{os.urandom(4).hex()}"


@pytest.fixture
def names(source, scratch):
    """Gives names that no other test uses, and drops those databases and logins afterwards."""
    given = []

    def name(text: str) -> str:
        given.append(unique(text))
        return given[-1]

    yield name
    for server in (source, scratch):
        server.drop(*given)


def fill(server, db: str) -> None:
    """A bit of everything that an application may have in its database."""
    data = server.query("select convert(nvarchar(300), serverproperty('InstanceDefaultDataPath'))")[
        0
    ][0]
    server.run(
        f"create database [{db}] collate Latin1_General_100_CS_AS_SC",
        f"alter database [{db}] add filegroup later",
        f"alter database [{db}] add file (name = 'more, data', filename = '{data}{db}_more.ndf')"
        " to filegroup later",
        f"alter database [{db}] add filegroup in_memory contains memory_optimized_data",
        f"alter database [{db}] add file (name = 'memory', filename = '{data}{db}_memory')"
        " to filegroup in_memory",
    )
    server.run(
        "create schema sales",
        "create sequence sales.numbers start with 500",
        "create type sales.short_text from nvarchar(60) not null",
        "create table customers (id int identity primary key, name sales.short_text unique,"
        " country char(2) default 'PK', friend int references customers (id))",
        "insert into customers (name) select top 900 'c' + convert(varchar(10),"
        " row_number() over (order by a.object_id)) from sys.all_columns a",
        "update customers set friend = 901 - id",
        "create table sales.[Order. Lines ü] (id int primary key, qty int check (qty > 0),"
        " note nvarchar(200), twice as qty * 2 persisted, photo varbinary(max), doc xml,"
        " big bigint)"
        " on later",
        "insert into sales.[Order. Lines ü] (id, qty, note, photo, doc, big)"
        " select id, id % 7 + 1, N'it''s ),(' + nchar(1584) + nchar(1582), 0x00FF270A,"
        " '<a b=\"1\"/>', 9223372036854775807 from customers",
        "create index [by note] on sales.[Order. Lines ü] (note) include (qty) where qty > 2",
        "create table heap (v uniqueidentifier default newid(), t datetimeoffset, f float)",
        "insert into heap (t, f) values ('2026-06-01 00:00:00.1234567 +05:00', 0.1), (null, 1e308)",
        "create table empty_one (id int)",
        "create table fast (id int primary key nonclustered, v nvarchar(40))"
        " with (memory_optimized = on, durability = schema_and_data)",
        "insert into fast values (1, 'one'), (2, 'two')",
        "create partition function by_id (int) as range right for values (100, 500)",
        "create partition scheme spread as partition by_id all to ([PRIMARY])",
        "create table parts (id int, v int) on spread (id)",
        "insert into parts select id, 1 from customers",
        "create table changes (id int primary key, v int,"
        " a datetime2 generated always as row start, b datetime2 generated always as row end,"
        " period for system_time (a, b))"
        " with (system_versioning = on (history_table = dbo.changes_before))",
        "insert into changes (id, v) values (1, 1); update changes set v = 2",
        "create view names as select name from customers",
        "create function twice (@v int) returns int as begin return @v * 2 end",
        "create procedure sales.add_one as insert into heap (f) values (1)",
        "create trigger on_heap on heap after insert as set nocount on",
        "create trigger on_schema on database for drop_synonym as print 'x'",
        "create synonym people for customers",
        "create columnstore index fast_scan on parts (id, v)",
        db=db,
    )


@pytest.fixture(scope="session")
def shop(source):
    name = unique("shop")
    fill(source, name)
    yield name
    source.drop(name)


@pytest.fixture
def small(source, names):
    name = names("small")
    source.run(f"create database [{name}]")
    source.run(
        "create table notes (id int primary key, body nvarchar(100))",
        "insert into notes select top 40 row_number() over (order by object_id), 'keep-me-hidden'"
        " from sys.all_columns",
        db=name,
    )
    return name


def make_config(tmp_path, server, target, databases, **extra) -> Config:
    end = server.endpoint
    data = {
        "source": {
            "engine": "sqlserver",
            "host": end.host,
            "port": end.port,
            "user": end.user,
            "password_env": "MSSQL_SOURCE_PW",
            "server_dir": end.server_dir,
            "local_dir": end.local_dir,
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
    return [n for n in server.databases() if n.startswith("backup_guard_rt_")]


def left_in(server) -> list[str]:
    return server.endpoint.folder.names("backup_guard_")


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


def logins_in(run) -> str:
    """The text of the file, also when it is encrypted."""
    with open_file(next(run.path.glob("globals.sql*"))) as fh:
        return fh.read().decode()


def failed_backup(cfg) -> str:
    run = run_backup(cfg)
    assert run.status == "failed"
    return " ".join(run.data["errors"])


@pytest.fixture(scope="session")
def _shop_backup(tmp_path_factory, source, scratch, shop, _sqlserver):
    os.environ["MSSQL_SOURCE_PW"] = source.endpoint.password
    return good_backup(make_config(tmp_path_factory.mktemp("shared"), source, scratch, shop))


@pytest.fixture
def backup(tmp_path, _shop_backup):
    """A backup of `shop` that belongs to this test alone."""
    folder = tmp_path / "backups" / _shop_backup.run_id
    folder.parent.mkdir(mode=0o700)
    shutil.copytree(_shop_backup.path, folder)
    return Run.load(folder)


# ----------------------------------------------------------------------------- the good case


def test_backup_verify_restore(tmp_path, source, scratch, shop, backup):
    checks = [
        {
            "name": "view",
            "database": shop,
            "sql": "select iif(count(*) = 900, 1, 0) from names",
        },
        {"name": "code", "database": shop, "sql": "select dbo.twice(4) - 7"},
    ]
    cfg = make_config(tmp_path, source, scratch, shop, restore_test={"checks": checks})
    dump = dump_of(backup, shop)
    rows = dump["table_rows"]
    assert rows["dbo.customers"] == rows["sales.Order. Lines ü"] == rows["dbo.parts"] == 900
    assert rows["dbo.heap"] == 2 and rows["dbo.changes_before"] == 1
    assert set(rows) - set(dump["exact_counts"]) == {"dbo.fast"}
    assert dump["objects"]["foreign key constraint"] == 1
    assert dump["objects"]["view"] == 1 and dump["objects"]["sql trigger"] == 1
    assert dump["settings"]["collation"] == "Latin1_General_100_CS_AS_SC"
    result = proven(cfg, backup)
    found = checks_of(result, shop)
    assert "CHECKDB" in found[RESTORE]["detail"]
    assert "7 exact" in found["row counts"]["detail"]
    assert not copies(scratch) and not left_in(source) and not left_in(scratch)


def test_every_value_survives(tmp_path, source, scratch, shop, backup, names):
    cfg = write_config(tmp_path, make_config(tmp_path, source, scratch, shop))
    copy = names("copy")
    out = invoke(cfg, "restore", "-d", shop, "--to", scratch.dsn, "--as", copy)
    assert f"created database {copy}" in out and "7 exact" in out
    assert "was on, and is off now: Service Broker" in out
    assert scratch.contents(copy) == source.contents(shop)
    # It works on: new rows, code and changes of structure
    scratch.run(
        "insert into customers (name) values ('new')",
        "exec sales.add_one",
        "drop view names",
        db=copy,
    )
    access = f"select user_access from sys.databases where name = '{copy}'"
    assert scratch.query(access) == [(0,)]
    assert "already exists" in invoke(
        cfg, "restore", "-d", shop, "--to", scratch.dsn, "--as", copy, code=1
    )


def test_a_copy_beside_the_original(tmp_path, source, scratch, shop, backup, names):
    before = source.contents(shop)
    cfg = write_config(tmp_path, make_config(tmp_path, source, scratch, shop))
    out = invoke(cfg, "restore", "-d", shop, "--to", source.dsn, "--as", names("be]side"))
    assert "row counts" in out
    assert source.contents(shop) == before


def test_logins_come_back_with_their_users(tmp_path, source, scratch, small, names):
    login, role = names("log'in"), names("role")
    source.run(
        f"create login [{login}] with password = '{sqlserver_servers.LOGIN_PASSWORD}',"
        f" default_database = [{small}], check_policy = off",
        f"create server role [{role}]",
        f"alter server role [{role}] add member [{login}]",
        f"grant view server state to [{role}] with grant option",
        f"deny alter trace to [{login}]",
    )
    source.run(
        f"create user worker for login [{login}]", "grant select on notes to worker", db=small
    )
    try:
        cfg = make_config(
            tmp_path,
            source,
            scratch,
            small,
            backup={"include_globals": True, "include_role_passwords": True},
        )
        run = good_backup(cfg)
        text = logins_in(run)
        assert sqlserver_servers.LOGIN_PASSWORD not in text and " HASHED" in text
        out = invoke(write_config(tmp_path, cfg), "restore", "-d", small, "--to", scratch.dsn)
        assert "users without a login on this server: worker" in out
        for _ in range(2):  # running it twice does no harm
            scratch.run(*text.split("\nGO\n"))
        user = replace(scratch.endpoint, user=login, password=sqlserver_servers.LOGIN_PASSWORD)
        with user.connect(small) as conn:  # the same password and the same rights as before
            assert conn.one("select count(*) from notes") == 40
            assert conn.one("select has_perms_by_name(null, null, 'VIEW SERVER STATE')") == 1
            assert conn.one("select has_perms_by_name(null, null, 'ALTER TRACE')") == 0
        without = make_config(tmp_path, source, scratch, small, backup={"include_globals": True})
        time.sleep(1)
        text = logins_in(good_backup(without))
        assert "HASHED" not in text and "DISABLE" in text
        scratch.drop(login)
        scratch.run(*text.split("\nGO\n"))
        with pytest.raises(ServerFailed, match="[Ll]ogin"):
            with user.connect():
                pass
    finally:
        for server in (source, scratch):
            server.drop(login)
            server.run(f"if suser_id(N'{role}') is not null drop server role [{role}]")


def test_all_databases_and_odd_names(tmp_path, source, scratch, names):
    odd = names("Straße '1'; --]")
    left_out, off = names("left_out"), names("off")
    for name in (odd, left_out, off):
        source.run(f"create database [{name.replace(']', ']]')}]")
    source.run(f"alter database [{off}] set offline")
    cfg = make_config(
        tmp_path, source, scratch, "all", source={"databases": "all", "exclude": [left_out]}
    )
    found = engine_for("sqlserver").databases(source.endpoint, [left_out])
    assert odd in found and left_out not in found and off not in found
    assert not {"master", "msdb", "tempdb", "model"} & set(found)
    cfg = make_config(tmp_path, source, scratch, odd, more=["msdb"])
    result = proven(cfg)
    assert {d["database"] for d in result["databases"]} == {odd, "msdb"}
    source.run(f"alter database [{off}] set online")


@pytest.mark.parametrize("native", [True, False])
def test_with_and_without_compression(tmp_path, source, scratch, small, native, monkeypatch):
    if not native:  # as on Express, which cannot compress a backup itself
        monkeypatch.setattr(sqlserver, "_EXPRESS", 3)
    cfg = make_config(tmp_path, source, scratch, small)
    run = good_backup(cfg)
    dump = dump_of(run, small)
    assert dump["name"].removesuffix(".age").endswith(".bak" if native else ".bak.gz")
    assert (
        dump["size"] < 1_500_000 and stat.S_IMODE((run.path / dump["name"]).stat().st_mode) == 0o600
    )
    assert (dump["plain_size"] < 1_500_000) is native
    proven(cfg, run)
    time.sleep(1)
    monkeypatch.undo()
    os.environ["MSSQL_SOURCE_PW"] = source.endpoint.password
    cfg = make_config(tmp_path, source, scratch, small, backup={"compress": 0})
    run = good_backup(cfg)
    assert dump_of(run, small)["plain_size"] > 2_000_000
    proven(cfg, run)


def test_writing_goes_on_during_the_backup(tmp_path, source, scratch, small):
    """Tables that change are only compared to estimates, and those that don't exactly."""
    source.run(
        "create table busy (id int identity, v char(2000) default 'x')",
        "insert into busy (v) select top 20000 'y' from sys.all_columns a, sys.all_columns b",
        "create table waiting (id int)",
        "insert into waiting select top 5000 1 from sys.all_columns",
        db=small,
    )
    stop = threading.Event()

    def write():
        with source.connect(small) as conn:
            while not stop.is_set():
                conn.query("insert into busy default values")

    def hold():
        with source.connect(small) as conn:
            conn.query("begin tran; delete top (100) from waiting")
            stop.wait(60)
            conn.query("rollback")

    threads = [threading.Thread(target=f) for f in (write, hold)]
    for thread in threads:
        thread.start()
    try:
        time.sleep(1)
        cfg = make_config(tmp_path, source, scratch, small)
        run = good_backup(cfg)
    finally:
        stop.set()
        for thread in threads:
            thread.join()
    dump = dump_of(run, small)
    assert dump["exact_counts"] == ["dbo.notes"]
    assert dump["table_rows"]["dbo.busy"] >= 20000
    proven(cfg, run)


# --------------------------------------------------------------------------------- failures


def test_restore_test_catches_what_is_missing(tmp_path, source, scratch, shop, backup):
    cfg = make_config(tmp_path, source, scratch, shop)
    dump = dump_of(backup, shop)
    dump["table_rows"]["dbo.lost"] = 5
    dump["table_rows"]["dbo.customers"] = 901
    dump["objects"]["view"] = 2
    result = run_restore_test(cfg, backup)
    found = checks_of(result, shop)
    assert not result["ok"]
    assert "lost" in found["tables"]["detail"]
    assert "900 rows, backup had exactly 901" in found["row counts"]["detail"]
    assert "1 view instead of 2" in found[OBJECTS]["detail"]
    assert not copies(scratch)


def test_damaged_files_are_detected(tmp_path, source, scratch, small, plain_files):
    cfg = make_config(tmp_path, source, scratch, small, backup={"compress": 0})
    run = good_backup(cfg)
    dump = dump_of(run, small)
    path = run.path / dump["name"]
    whole = path.read_bytes()
    at = whole.index("keep-me-hidden".encode("utf-16-le"))
    path.write_bytes(whole[:at] + b"X" + whole[at + 1 :])
    assert "checksum" in " ".join(verify_run(run, save=False)["problems"])
    # Even when the manifest agrees with it, the server finds the wrong page.
    dump["sha256"] = sha256_file(path)
    result = run_restore_test(cfg, run)
    assert not result["ok"]
    assert "detected an error on page" in checks_of(result, small)[RESTORE]["detail"]
    assert not copies(scratch) and not left_in(scratch)
    path.write_bytes(whole[: len(whole) // 2])
    dump["sha256"], dump["size"] = sha256_file(path), path.stat().st_size
    assert "instead of" in " ".join(verify_run(run, save=False)["problems"])


def test_a_damaged_source_fails_the_backup(tmp_path, source, scratch, small):
    """The server checks every page that it backs up."""
    source.run(f"alter database [{small}] set recovery simple")
    page = source.query(
        "select top 1 allocated_page_page_id from sys.dm_db_database_page_allocations("
        "db_id(), object_id('notes'), 1, null, 'DETAILED') where page_type = 1",
        small,
    )[0][0]
    source.run(
        f"alter database [{small}] set single_user with rollback immediate;"
        f" dbcc writepage([{small}], 1, {page}, 4000, 1, 0x45, 1);"
        f" alter database [{small}] set multi_user"
    )
    cfg = make_config(tmp_path, source, scratch, small)
    assert "detected an error on page" in failed_backup(cfg)
    assert not left_in(source)


def test_missing_database_fails_the_run_but_not_the_others(tmp_path, source, scratch, small):
    cfg = make_config(tmp_path, source, scratch, small, more=["not_there"])
    run = run_backup(cfg)
    assert run.status == "failed"
    assert "not_there" in " ".join(run.data["errors"])
    assert dump_of(run, small)


def test_the_source_is_refused_as_scratch_server(tmp_path, source, small):
    cfg = make_config(tmp_path, source, source, small)
    run = good_backup(cfg)
    with pytest.raises(RestoreTestError, match="is the server being backed up"):
        run_restore_test(cfg, run)
    allowed = make_config(tmp_path, source, source, small, restore_test={"allow_same_server": True})
    proven(allowed, run)
    assert not copies(source)


def test_a_copy_is_dropped_even_when_the_test_breaks(tmp_path, source, scratch, small, monkeypatch):
    cfg = make_config(tmp_path, source, scratch, small)
    run = good_backup(cfg)

    def broken(*_):
        raise RuntimeError("the network is gone")

    monkeypatch.setattr(sqlserver.SQLServer, "tables", broken)
    assert not run_restore_test(cfg, run)["ok"]
    assert not copies(scratch) and not left_in(scratch)


def test_folders_that_are_not_the_same(tmp_path, source, scratch, small):
    cfg = make_config(tmp_path, source, scratch, small, source={"local_dir": str(tmp_path)})
    assert "have to be the same folder" in failed_backup(cfg)
    out = invoke(write_config(tmp_path, cfg), "doctor", code=1)
    assert "have to be the same folder" in out


def test_a_backup_waits_for_another_one(tmp_path, source, scratch, small, monkeypatch):
    calls = []
    real = sqlserver.Connection.query

    def query(self, sql, *values):
        if sql.startswith("backup database") and not calls:
            calls.append(sql)
            raise ServerFailed("operations on a database must be serialized", (3023, 3013))
        return real(self, sql, *values)

    monkeypatch.setattr(sqlserver.Connection, "query", query)
    monkeypatch.setattr(sqlserver.time, "sleep", lambda _: None)
    good_backup(make_config(tmp_path, source, scratch, small))
    assert calls


def test_a_backup_that_takes_too_long_is_stopped(tmp_path, source, scratch, small):
    source.run(
        "create table wide (v char(8000) default 'x')",
        "insert into wide (v) select top 60000 'y' from sys.all_columns a, sys.all_columns b",
        db=small,
    )
    cfg = make_config(tmp_path, source, scratch, small, backup={"timeout": "1s"})
    run = run_backup(cfg)
    if run.status == "failed":  # a fast disk may win
        assert "in time" in " ".join(run.data["errors"])
        assert not left_in(source)
        time.sleep(1)
        assert not source.query(
            "select 1 from sys.dm_exec_requests where command = 'BACKUP DATABASE'"
        )


def test_the_rights_in_the_docs_are_enough(tmp_path, source, scratch, small, names, monkeypatch):
    user = names("backup_guard")
    source.run(
        f"create login [{user}] with password = '{sqlserver_servers.LOGIN_PASSWORD}'",
        f"grant view server state, view any definition, connect any database to [{user}]",
        f"grant select all user securables, create any database to [{user}]",
    )
    source.run(
        f"create user [{user}] for login [{user}]",
        f"alter role db_backupoperator add member [{user}]",
        db=small,
    )
    monkeypatch.setenv("LESS_PW", sqlserver_servers.LOGIN_PASSWORD)
    cfg = make_config(
        tmp_path,
        source,
        scratch,
        small,
        source={"user": user, "password_env": "LESS_PW"},
        backup={"include_globals": True},
    )
    run = good_backup(cfg)
    assert dump_of(run, small)["exact_counts"] == ["dbo.notes"]
    proven(cfg, run)
    findings = engine_for("sqlserver").source_findings(cfg)
    bad = [text for ok, text in findings if not ok and "every user can look" not in text]
    assert not bad
    source.run(f"revoke view server state from [{user}]")
    findings = engine_for("sqlserver").source_findings(cfg)
    assert any("GRANT VIEW SERVER STATE" in text for ok, text in findings if not ok)
    everything = make_config(
        tmp_path,
        source,
        scratch,
        small,
        source={"user": user, "password_env": "LESS_PW"},
        backup={"include_globals": True, "include_role_passwords": True},
    )
    assert "CONTROL SERVER" in failed_backup(everything)


def test_no_password_in_any_file(tmp_path, source, scratch, small):
    cfg = make_config(tmp_path, source, scratch, small, backup={"include_globals": True})
    out = invoke(write_config(tmp_path, cfg), "run")
    assert "OK" in out
    assert not files_with(tmp_path / "backups", source.endpoint.password.encode())


def test_others_in_the_group_only(tmp_path, source):
    """The file for the server is open to the same users as its folder, and to nobody else."""
    folder = replace(source.endpoint.folder, local_dir=tmp_path)
    for mode, expected in ((0o2770, 0o660), (0o700, 0o600), (0o777, 0o666)):
        tmp_path.chmod(mode)
        assert stat.S_IMODE(folder.make("x").stat().st_mode) == expected


@pytest.mark.parametrize(
    ("mode", "works"), [("disable", True), ("require", True), ("verify-full", False)]
)
def test_encrypted_connections(source, mode, works):
    end = replace(source.endpoint, sslmode=mode)
    ask = "select encrypt_option from sys.dm_exec_connections where session_id = @@spid"
    if not works:  # its certificate is one that it made itself
        with pytest.raises(ServerFailed, match="not trusted"):
            with end.connect():
                pass
        return
    with end.connect() as conn:
        assert conn.one(ask) == ("FALSE" if mode == "disable" else "TRUE")


def test_wrong_password_and_no_server(source):
    with pytest.raises(ServerFailed) as failed:
        with replace(source.endpoint, password="Wr0ng#secret").connect():
            pass
    assert "Login failed" in str(failed.value) and "Wr0ng" not in str(failed.value)
    with pytest.raises(ServerFailed):
        with replace(source.endpoint, port=1).connect():
            pass


def test_transparent_encryption(tmp_path, source, scratch, small, names, caplog):
    """Its backups are useless without the certificate, so the tool says which one it is."""
    certificate = names("certificate")
    source.run(
        "if not exists (select 1 from sys.symmetric_keys where name = '##MS_DatabaseMasterKey##')"
        " create master key encryption by password = 'T3st#only_passw0rd'",
        f"create certificate [{certificate}] with subject = 'test only'",
    )
    try:
        source.run(
            "create database encryption key with algorithm = aes_256"
            f" encryption by server certificate [{certificate}]",
            f"alter database [{small}] set encryption on",
            db=small,
        )
        for _ in range(60):
            if source.query(
                f"select encryption_state from sys.dm_database_encryption_keys"
                f" where database_id = db_id('{small}')"
            ) == [(3,)]:
                break
            time.sleep(1)
        cfg = make_config(tmp_path, source, scratch, small)
        run = good_backup(cfg)
        assert dump_of(run, small)["settings"]["encrypted_by"] == certificate
        assert certificate in caplog.text
        assert dump_of(run, small)["plain_size"] < 1_500_000
        result = run_restore_test(cfg, run)
        assert "certificate" in checks_of(result, small)[RESTORE]["detail"]
        assert not copies(scratch)
        same = make_config(
            tmp_path, source, source, small, restore_test={"allow_same_server": True}
        )
        proven(same, run)
    finally:
        source.drop(small)
        source.run(f"drop certificate [{certificate}]")


def test_cli_full_cycle(tmp_path, source, scratch, small):
    cfg = write_config(tmp_path, make_config(tmp_path, source, scratch, small))
    out = invoke(cfg, "run")
    assert "restored and checked" in out
    assert "HEALTHY" in invoke(cfg, "status")
    assert "SQL Server" in invoke(cfg, "doctor", code=1)  # no alerts are configured
