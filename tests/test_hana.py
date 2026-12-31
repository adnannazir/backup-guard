"""SAP HANA end to end, against a real system (see hana_servers.py).

Creating, recovering and dropping a tenant takes about a minute and a half, so the tests share
one tenant and look at as much as possible in each restore.
"""

from __future__ import annotations

import os
import shutil
import threading
import time
from dataclasses import replace

import pytest

from backup_guard import hana
from backup_guard.backup import run_backup
from backup_guard.config import Config
from backup_guard.crypto import open_file
from backup_guard.engine import engine_for
from backup_guard.hanatools import HanaFailed
from backup_guard.manifest import Run, sha256_file
from backup_guard.restore_test import RestoreTestError, run_restore_test
from backup_guard.verify import verify_run

from . import hana_servers
from .conftest import files_with
from .test_integration import checks_of, dump_of, invoke, write_config

pytestmark = pytest.mark.hana

RECOVER = "RECOVER DATA"
OBJECTS = "indexes, views, procedures, users"


@pytest.fixture(scope="session")
def system():
    return hana_servers.System(hana_servers.SYSTEM)


@pytest.fixture(autouse=True)
def _passwords(system, monkeypatch):
    monkeypatch.setenv("HANA_SOURCE_PW", system.endpoint.password)
    monkeypatch.setenv("HANA_TENANT_PW", hana_servers.PASSWORD)


@pytest.fixture(scope="session")
def shop(system):
    """A tenant with a bit of everything that an application may have."""
    name = f"SHOP_{os.urandom(3).hex().upper()}"
    system.create(name)
    word = f'password "{hana_servers.PASSWORD}" no force_first_password_change'
    system.run(
        f"create user app {word}",
        f"create user backup_guard {word}",
        "grant catalog read to backup_guard",
        "create role readers",
        tenant=name,
    )
    system.run(
        "create column table customers (id int generated always as identity primary key,"
        " name nvarchar(60) not null unique, country char(2) default 'PK', friend int)",
        "insert into customers (name) select 'c' || element_number"
        " from series_generate_integer(1, 0, 900)",
        'create column table "Order. Lines ü" (id int primary key, qty int, note nvarchar(200),'
        " photo blob, doc nclob, exact decimal(38, 10), t timestamp, f double,"
        " foreign key (id) references customers (id))",
        "insert into \"Order. Lines ü\" select id, mod(id, 7) + 1, 'it''s ),(' || nchar(1584),"
        " to_blob(hextobin('00FF270A')), to_nclob('long'), 1234567890123456789012345678.0123456789,"
        " '2026-06-01 00:00:00.1234567', 0.1 from customers",
        "create row table settings (k nvarchar(20) primary key, v nvarchar(100))",
        "insert into settings values ('a', 'keep-me-hidden')",
        "create column table parts (id int, v int) partition by range (id)"
        " (partition 0 <= values < 100, partition others)",
        "insert into parts select id, 1 from customers",
        "create column table empty_one (id int)",
        "create view names as select name from customers",
        "create function twice (v int) returns r int as begin r = :v * 2; end",
        "create procedure add_one as begin insert into settings values ('b', 'x'); end",
        "create sequence numbers start with 500",
        "create synonym people for customers",
        "create index by_note on customers (country)",
        # Rows in both parts of a table, and versions of rows that are not needed any more
        "merge delta of customers",
        "update customers set friend = 901 - id",
        "delete from parts where id > 800",
        tenant=name,
        user="APP",
    )
    yield name
    system.drop(name)


def make_config(tmp_path, system, databases, **extra) -> Config:
    end = system.endpoint
    data = {
        "source": {
            "engine": "hana",
            "host": end.host,
            "port": end.port,
            "user": end.user,
            "password_env": "HANA_SOURCE_PW",
            "tenant_user": "BACKUP_GUARD",
            "tenant_password_env": "HANA_TENANT_PW",
            "server_dir": end.server_dir,
            "local_dir": end.local_dir,
            "databases": databases if databases == "all" else [databases, *extra.pop("more", ())],
        },
        "backup": {
            "storage": str(tmp_path / "backups"),
            "min_free_space_gb": 0.01,
            "include_globals": False,
            "compress": 1,
        },
        "retention": {"daily": 2, "weekly": 0, "monthly": 0},
        "restore_test": {"target": system.dsn, "allow_same_server": True},
    }
    for section, values in extra.items():
        data[section] = {**data.get(section, {}), **values}
    return Config.model_validate(data)


def copies(system) -> list[str]:
    return [n for n in system.tenants() if n.startswith("BACKUP_GUARD_RT_")]


def left_in(system) -> list[str]:
    return system.endpoint.folder.names("backup_guard_")


def good_backup(cfg):
    run = run_backup(cfg)
    assert run.ok, run.data["errors"]
    assert verify_run(run)["ok"]
    run.save()
    return run


@pytest.fixture(scope="session")
def _shop_backup(tmp_path_factory, system, shop):
    os.environ["HANA_SOURCE_PW"] = system.endpoint.password
    os.environ["HANA_TENANT_PW"] = hana_servers.PASSWORD
    return good_backup(make_config(tmp_path_factory.mktemp("shared"), system, shop))


@pytest.fixture
def backup(tmp_path, _shop_backup):
    """A backup of `shop` that belongs to this test alone."""
    folder = tmp_path / "backups" / _shop_backup.run_id
    folder.parent.mkdir(mode=0o700)
    shutil.copytree(_shop_backup.path, folder)
    return Run.load(folder)


# ----------------------------------------------------------------------------- the good case


def test_backup_verify_restore(tmp_path, system, shop, backup):
    checks = [
        {"name": "any", "database": shop, "sql": "select 1 from dummy"},
        {
            "name": "view of another user",
            "database": shop,
            "sql": "select case when count(*) = 900 then 1 else 0 end from app.names;",
        },
        {"name": "wrong", "database": shop, "sql": "select 0 from dummy"},
    ]
    cfg = make_config(tmp_path, system, shop, restore_test={"checks": checks})
    dump = dump_of(backup, shop)
    rows = dump["table_rows"]
    assert rows["APP.CUSTOMERS"] == rows["APP.Order. Lines ü"] == 900
    assert rows["APP.PARTS"] == 800 and rows["APP.SETTINGS"] == 1
    assert set(rows) - set(dump["exact_counts"]) == {
        "APP.SETTINGS",  # a row table
        "APP.EMPTY_ONE",  # not in memory
    }
    assert dump["objects"]["view"] == 1 and dump["objects"]["sequence"] >= 1
    assert set(dump["parts"]) == {"databackup_0_1", "databackup_2_1"}
    # What is missing is noticed too, all in one restore.
    dump["table_rows"]["APP.LOST"] = 5
    dump["table_rows"]["APP.PARTS"] = 801
    dump["objects"]["view"] = 2
    result = run_restore_test(cfg, backup)
    found = checks_of(result, shop)
    assert found[RECOVER]["ok"] and "found nothing" in found[RECOVER]["detail"]
    assert found["any"]["ok"] and found["view of another user"]["ok"]
    assert not found["wrong"]["ok"]
    assert "LOST" in found["tables"]["detail"]
    assert "800 rows, backup had exactly 801" in found["row counts"]["detail"]
    assert found["row counts"]["detail"].count("backup had") == 1
    assert "2 exact" in found["row counts"]["detail"]
    assert "1 view instead of 2" in found[OBJECTS]["detail"]
    assert not copies(system) and not left_in(system)


def test_cli_full_cycle(tmp_path, system, shop):
    cfg = make_config(tmp_path, system, shop, backup={"include_globals": True})
    path = write_config(tmp_path, cfg)
    out = invoke(path, "run")
    assert "restored and checked" in out
    run = next((tmp_path / "backups").glob("*Z"))
    with open_file(next(run.glob("globals.sql*"))) as fh:
        text = fh.read().decode()
    assert f"CREATE DATABASE {shop}" in text and "ALTER SYSTEM ALTER CONFIGURATION" in text
    for word in (system.endpoint.password, hana_servers.PASSWORD):
        assert not files_with(tmp_path / "backups", word.encode())
    assert "SAP HANA" in invoke(path, "doctor", code=1)  # no alerts are configured
    assert not copies(system) and not left_in(system)


def test_a_new_tenant_with_everything_in_it(tmp_path, system, shop, backup):
    cfg = write_config(tmp_path, make_config(tmp_path, system, shop))
    name = f"copy_{os.urandom(3).hex()}"
    to = f"{system.dsn} tenant_user=BACKUP_GUARD tenant_password={hana_servers.PASSWORD}"
    everything = [
        "select * from customers order by id",
        'select id, qty, note, bintohex(photo), to_nvarchar(doc), exact, t, f from "Order. Lines ü"'
        " order by id",
        "select * from settings",
        "select * from parts order by id",
        "select twice(4) from dummy",
    ]
    try:
        # Its own user may not read or load tables, which is said, and nothing else is wrong.
        out = invoke(cfg, "restore", "-d", shop, "--to", to, "--as", name, code=1)
        assert "GRANT TABLE ADMIN" in out
        for sql in everything:
            there = system.query(sql, name.upper(), "APP")
            assert there == system.query(sql, shop, "APP") and there
        system.run("insert into empty_one values (1)", tenant=name.upper(), user="APP")
        again = invoke(cfg, "restore", "-d", shop, "--to", to, "--as", name, code=1)
        assert "already exists" in again
    finally:
        system.drop(name)


def test_writing_goes_on_during_the_backup(tmp_path, system, shop):
    system.run(
        "create column table busy (id int, v nvarchar(100))",
        "create column table waiting (id int)",
        "insert into waiting select element_number from series_generate_integer(1, 0, 500)",
        tenant=shop,
        user="APP",
    )
    stop = threading.Event()

    def write():
        with system.connect(shop, "APP") as conn:
            while not stop.is_set():
                conn.query("insert into busy values (1, 'x')")

    def hold():
        with system.connect(shop, "APP") as conn:
            conn.raw.setautocommit(False)
            conn.query("delete from waiting where id < 100")
            stop.wait(60)
            conn.raw.rollback()

    threads = [threading.Thread(target=f) for f in (write, hold)]
    for thread in threads:
        thread.start()
    try:
        time.sleep(1)
        run = good_backup(make_config(tmp_path, system, shop))
    finally:
        stop.set()
        for thread in threads:
            thread.join()
        system.run("drop table busy", "drop table waiting", tenant=shop, user="APP")
    exact = dump_of(run, shop)["exact_counts"]
    assert "APP.CUSTOMERS" in exact
    assert "APP.BUSY" not in exact and "APP.WAITING" not in exact


# --------------------------------------------------------------------------------- failures


def test_damaged_files_are_detected(tmp_path, system, shop, plain_files):
    cfg = make_config(tmp_path, system, shop, backup={"compress": 0})
    run = good_backup(cfg)
    dump = dump_of(run, shop)
    path = run.path / dump["name"]
    whole = path.read_bytes()
    at = whole.index(b"keep-me-hidden")
    path.write_bytes(whole[:at] + b"X" + whole[at + 1 :])
    assert "checksum" in " ".join(verify_run(run, save=False)["problems"])
    # Even when the manifest agrees with it, HANA finds the wrong page.
    dump["sha256"] = sha256_file(path)
    result = run_restore_test(cfg, run)
    assert not checks_of(result, shop)[RECOVER]["ok"]
    assert not copies(system) and not left_in(system)
    path.write_bytes(whole[: len(whole) // 2])
    dump["sha256"], dump["size"] = sha256_file(path), path.stat().st_size
    assert "cannot be read" in " ".join(verify_run(run, save=False)["problems"])


def test_what_cannot_be_backed_up_says_why(tmp_path, system, shop):
    cfg = make_config(tmp_path, system, shop, more=["SYSTEMDB", "NOT_THERE"])
    run = run_backup(cfg)
    errors = " ".join(run.data["errors"])
    assert run.status == "failed" and dump_of(run, shop)
    assert "SAP's tools" in errors and "NOT_THERE" in errors
    time.sleep(1)
    cfg = make_config(tmp_path, system, shop, source={"tenant_user": "NOBODY"})
    assert "refuses the user NOBODY" in " ".join(run_backup(cfg).data["errors"])


def test_folders_that_are_not_the_same(tmp_path, system, shop):
    cfg = make_config(tmp_path, system, shop, source={"local_dir": str(tmp_path)})
    run = run_backup(cfg)
    assert "have to be the same folder" in " ".join(run.data["errors"])
    system.endpoint.folder.remove(*left_in(system))


def test_the_source_is_refused_as_scratch_server(tmp_path, system, shop, backup):
    cfg = make_config(tmp_path, system, shop, restore_test={"allow_same_server": False})
    with pytest.raises(RestoreTestError, match="is the server being backed up"):
        run_restore_test(cfg, backup)


def test_which_tenants(system, shop):
    engine = engine_for("hana")
    found = engine.databases(system.endpoint, [])
    assert shop in found and "SYSTEMDB" not in found
    assert shop not in engine.databases(system.endpoint, [shop.lower()])


def test_the_rights_in_the_docs_are_enough(tmp_path, system, shop, monkeypatch):
    user = f"BG_{os.urandom(3).hex().upper()}"
    system.run(
        f'create user {user} password "{hana_servers.PASSWORD}" no force_first_password_change',
        f"grant catalog read to {user}",
    )
    try:
        source = {"user": user, "password_env": "HANA_TENANT_PW"}
        cfg = make_config(tmp_path, system, shop, source=source)
        findings = engine_for("hana").source_findings(cfg)
        assert any("GRANT DATABASE BACKUP OPERATOR" in text for ok, text in findings if not ok)
        system.run(f"grant database backup operator to {user}")
        findings = engine_for("hana").source_findings(cfg)
        assert not [t for ok, t in findings if not ok and "every user" not in t], findings
        run = good_backup(make_config(tmp_path, system, shop, source=source))
        system.run(f"revoke database backup operator from {user}")
        # And those for the scratch system
        target = replace(system.endpoint, user=user, password=hana_servers.PASSWORD)
        findings = engine_for("hana").scratch_findings(system.endpoint, target)
        assert sum("GRANT" in text for _, text in findings) == 2
        system.run(f"grant database admin, inifile admin to {user}")
        findings = engine_for("hana").scratch_findings(system.endpoint, target)
        assert not [t for ok, t in findings if not ok and "every user" not in t], findings
        monkeypatch.setenv("LESS_PW", hana_servers.PASSWORD)
        less = {
            "target": f"host={target.host} port={target.port} user={user}"
            f" server_dir={target.server_dir} local_dir={target.local_dir}",
            "password_env": "LESS_PW",
        }
        result = run_restore_test(make_config(tmp_path, system, shop, restore_test=less), run)
        assert result["ok"], result
        assert not copies(system)
    finally:
        system.run(f"drop user {user}")


@pytest.mark.parametrize(
    ("mode", "works"), [("disable", True), ("require", True), ("verify-full", False)]
)
def test_encrypted_connections(system, mode, works):
    end = replace(system.endpoint, sslmode=mode)
    if not works:  # its certificate is one that it made itself
        with pytest.raises(HanaFailed):
            with end.connect():
                pass
        return
    with end.connect() as conn:
        ask = "select is_encrypted from m_connections where connection_id = current_connection"
        assert conn.one(ask) == ("FALSE" if mode == "disable" else "TRUE")


def test_wrong_password(system):
    with pytest.raises(HanaFailed) as failed:
        with replace(system.endpoint, password="Wr0ngSecret").connect():
            pass
    assert "authentication failed" in str(failed.value) and "Wr0ng" not in str(failed.value)


def test_a_backup_waits_for_another_one(tmp_path, system, shop, monkeypatch):
    calls = []
    real = hana.Connection.one

    def one(self, sql, *values):
        if "state_name = 'running'" in sql and len(calls) < 2:
            calls.append(sql)
            return 1
        return real(self, sql, *values)

    monkeypatch.setattr(hana.Connection, "one", one)
    monkeypatch.setattr(hana.time, "sleep", lambda _: None)
    good_backup(make_config(tmp_path, system, shop))
    assert len(calls) == 2
