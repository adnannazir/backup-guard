"""The parts of the Oracle support that need no server."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from backup_guard import oracle
from backup_guard.config import Config
from backup_guard.engine import engine_for
from backup_guard.oracle import serious_errors
from backup_guard.oracletools import JobLog, OracleFailed, _open, quote, target_endpoint
from backup_guard.tools import ToolError

# As Data Pump writes it, shortened.
GOOD = """\
Starting "SYSTEM"."BACKUP_GUARD_1":
Processing object type SCHEMA_EXPORT/TABLE/TABLE_DATA
. . exported "SHOP"."ORDERS"                             10.58 MB   50000 rows
. . exported "SHOP"."Odd,name ü"                         5.523 KB       1 rows
. . exported "SHOP"."PARTS":"Rest"."SYS_SUBP291"         14.06 KB     801 rows
. . exported "SHOP"."PARTS":"SMALL"                      6.429 KB      99 rows
Job "SYSTEM"."BACKUP_GUARD_1" successfully completed at Fri Dec 25 11:31:18 2026 elapsed 0 00:00:35
"""
OLAP = """\
>>> ORA-31642: the following SQL statement fails:
BEGIN "SYS"."DBMS_CUBE_EXP".SCHEMA_CALLOUT(:1,0,1,'18.00.00.00.00'); END;
ORA-06512: at "SYS.DBMS_SYS_ERROR", line 86
ORA-06550: line 1, column 8:
PLS-00201: identifier 'SYS.DBMS_CUBE_EXP' must be declared
"""
LOST = """\
ORA-31693: Table data object "SHOP"."ORDERS" failed to load and is being skipped due to error:
ORA-02354: error in exporting/importing data
ORA-01555: snapshot too old: rollback segment number 3 with name "_SYSSMU3" too small
"""
NOT_MADE = """\
ORA-39083: Object type TABLE:"SHOP"."DOCUMENTS" failed to create with error:
ORA-01031: insufficient privileges

Failing sql is:
CREATE TABLE "SHOP"."DOCUMENTS" ("ID" NUMBER)
"""
END = 'Job "SYSTEM"."BACKUP_GUARD_1" completed with 2 error(s) at Fri Dec 25 11:31:18 2026\n'


def test_a_good_log():
    log = JobLog.parse(GOOD)
    assert log.complete and log.errors == []
    assert oracle._EXPORTED.findall(GOOD) == [
        ("ORDERS", "50000"),
        ("Odd,name ü", "1"),
        ("PARTS", "801"),
        ("PARTS", "99"),
    ]


def test_each_error_keeps_its_reason():
    log = JobLog.parse(OLAP + "Processing object type X\n" + LOST + LOST + NOT_MADE + END)
    assert log.complete and len(log.errors) == 4
    serious = serious_errors(log.errors)
    assert len(serious) == 3
    assert all("ORDERS" in e and "ORA-01555" in e for e in serious[:2])
    assert "DOCUMENTS" in serious[2] and "ORA-01031" in serious[2]


def test_a_log_that_stops_early():
    assert not JobLog.parse(GOOD.split("Job ")[0]).complete
    assert not JobLog.parse("").complete
    # The name of a table cannot pretend to be the end.
    fake = '. . exported "SHOP"."Job successfully completed"   5 KB   1 rows\n'
    assert not JobLog.parse(fake).complete


def test_notes_are_no_errors(caplog):
    clear = "ORA-39173: Encrypted data has been stored unencrypted in dump file set."
    assert (
        serious_errors([clear, 'ORA-39082: Object type VIEW:"A"."B" created with warnings']) == []
    )
    assert "encrypted columns are in the backup in clear text" in caplog.text


def test_target_forms():
    text = "host=db.example port=1522 service=APP user=backup password='it''s' directory=DUMPS"
    a = target_endpoint(text)
    assert (a.host, a.port, a.service, a.user, a.directory) == (
        "db.example",
        1522,
        "APP",
        "backup",
        "DUMPS",
    )
    b = target_endpoint("oracle://backup:p%40ss@db.example:1522/APP")
    assert (b.host, b.port, b.service, b.user, b.password) == (
        *(a.host, 1522, "APP"),
        "backup",
        "p@ss",
    )
    assert b.describe() == "backup@db.example:1522/APP/" and "p@ss" not in b.describe()


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("host=db.example", "needs a service"),
        ("host=db.example service=A port=x", "port 'x'"),
        ("host=db.example service=A colour=red", "'colour'"),
        ("host=db.example service=A sslmode=maybe", "sslmode 'maybe'"),
        ("oracle://db.example/A?x=1", "may hold user"),
        ("host='db.example", "not a valid connection string"),
    ],
)
def test_bad_targets(text, message):
    with pytest.raises(ToolError, match=message):
        target_endpoint(text)


def test_names():
    assert quote("it's; drop") == '"it\'s; drop"'
    with pytest.raises(ToolError):
        quote('a"b')
    assert oracle._in_list(["A", "it's"]) == "IN ('A', 'it''s')"


@pytest.mark.parametrize(
    ("statement", "expected"),
    [
        (
            'CREATE USER "A" IDENTIFIED BY VALUES \'S:12;T:34\'\n DEFAULT TABLESPACE "USERS"',
            'CREATE USER "A" NO AUTHENTICATION\n DEFAULT TABLESPACE "USERS"\n      ACCOUNT LOCK',
        ),
        ('CREATE USER "A" ACCOUNT LOCK', 'CREATE USER "A" NO AUTHENTICATION ACCOUNT LOCK'),
        (
            'CREATE USER "A" NO AUTHENTICATION',
            'CREATE USER "A" NO AUTHENTICATION\n      ACCOUNT LOCK',
        ),
        ('CREATE USER "A" IDENTIFIED EXTERNALLY', 'CREATE USER "A" IDENTIFIED EXTERNALLY'),
    ],
)
def test_accounts_without_passwords(statement, expected):
    assert oracle._without_password(statement) == expected


def test_configuration():
    def cfg(**source) -> Config:
        return Config.model_validate({"source": source, "backup": {"storage": "/tmp/x"}})

    source = cfg(engine="oracle", service="APP").source
    assert (source.port, source.user, source.directory) == (1521, "system", "DATA_PUMP_DIR")
    assert engine_for("oracle").name == "oracle"
    other = cfg(engine="oracle", service="APP2").source
    assert source.key != other.key  # two pluggable databases of one server
    with pytest.raises(ValidationError, match="service"):
        cfg(engine="oracle")
    with pytest.raises(ValidationError, match="service"):
        cfg(engine="mysql", service="APP")


def test_file_types(tmp_path):
    path = tmp_path / "SHOP.dmp"
    path.write_bytes(b"12345")
    engine = engine_for("oracle")
    assert engine.dump_problem(path, {"plain_size": 5}) is None
    assert "holds 5 bytes instead of 6" in engine.dump_problem(path, {"plain_size": 6})
    accounts = tmp_path / "globals.sql"
    accounts.write_text("-- some\n")
    assert engine.globals_problem(accounts) == "is not complete"


class Refusing:
    """A connection to a server that does not open the job at first."""

    def __init__(self, *codes: int) -> None:
        self.codes = list(codes)

    def call(self, block, outs, **binds):
        if self.codes:
            code = self.codes.pop(0)
            raise OracleFailed(f"ORA-{code}: job does not exist", code)
        return {"handle": 7, "problem": None}


def test_a_job_that_oracle_does_not_open_at_once(monkeypatch):
    pauses = []
    monkeypatch.setattr("backup_guard.oracletools.time.sleep", pauses.append)
    assert _open(Refusing(31626, 31626), "begin null; end;")["handle"] == 7
    assert pauses == [0.5, 1.0]
    for codes, left in (([31626] * 11, 3), ([1031, 31626], 1)):  # not for ever, and not everything
        conn = Refusing(*codes)
        with pytest.raises(OracleFailed):
            _open(conn, "begin null; end;")
        assert len(conn.codes) == left
