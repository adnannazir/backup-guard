"""The Oracle databases for the integration tests.

The tests need two databases that hold nothing of value, one to back up and one as the scratch
server. They create and drop accounts there. For example:

    export BACKUP_GUARD_TEST_ORACLE_SOURCE='host=... service=FREEPDB1 user=system password=...'
    export BACKUP_GUARD_TEST_ORACLE_SCRATCH='host=... service=FREEPDB1 user=system password=...'
"""

from __future__ import annotations

import os
import time
from contextlib import contextmanager

from backup_guard.oracletools import Endpoint, target_endpoint

SOURCE = os.environ.get("BACKUP_GUARD_TEST_ORACLE_SOURCE")
SCRATCH = os.environ.get("BACKUP_GUARD_TEST_ORACLE_SCRATCH")
USER_PASSWORD = "T3st#only_passw0rd"


def why_not() -> str | None:
    if SOURCE and SCRATCH:
        return None
    return "BACKUP_GUARD_TEST_ORACLE_SOURCE and BACKUP_GUARD_TEST_ORACLE_SCRATCH are not set"


class Server:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self.endpoint: Endpoint = target_endpoint(dsn)
        with self.endpoint.connect() as conn:
            self.version = conn.raw.version
        self.major = int(self.version.split(".")[0])

    @contextmanager
    def connect(self, schema: str | None = None):
        with self.endpoint.connect() as conn:
            if schema:
                conn.run(f'alter session set current_schema = "{schema}"')
            yield conn

    def run(self, *statements: str, schema: str | None = None) -> None:
        with self.connect(schema) as conn:
            for statement in statements:
                conn.run(statement)
            conn.raw.commit()

    def query(self, sql: str, schema: str | None = None, **binds) -> list[tuple]:
        with self.connect(schema) as conn:
            return [tuple(plain(v) for v in row) for row in conn.query(sql, **binds)]

    def create(self, name: str) -> None:
        """A schema to put tables into. Nobody can log in to it."""
        space = self.query(
            "select property_value from database_properties"
            " where property_name = 'DEFAULT_PERMANENT_TABLESPACE'"
        )[0][0]
        self.run(
            f'create user "{name}" no authentication account lock'
            f" default tablespace {space} quota unlimited on {space}"
        )

    def schemas(self) -> set[str]:
        return {r[0] for r in self.query("select username from dba_users")}

    def contents(self, schema: str) -> dict[str, list]:
        """Every row of every table."""
        tables = [
            name
            for (name,) in self.query(
                "select table_name from dba_tables where owner = :owner and nested = 'NO'"
                " and secondary = 'N' and (iot_type is null or iot_type = 'IOT')"
                " and table_name not like 'MLOG$%' and table_name not like 'RUPD$%'",
                owner=schema,
            )
        ]
        return {t: sorted(self.query(f'select * from "{schema}"."{t}"'), key=repr) for t in tables}

    def drop(self, *names: str) -> None:
        there = self.schemas()
        for name in names:
            if name in there:
                self.run(f'drop user "{name}" cascade')

    def jobs(self) -> list[str]:
        """Running Data Pump jobs of backup-guard."""
        rows = self.query(
            "select job_name from dba_datapump_jobs where state <> 'NOT RUNNING'"
            " and job_name like 'BACKUP#_GUARD%' escape '#'"
        )
        return [r[0] for r in rows]


def plain(value):
    """Objects and LOBs as something that can be compared."""
    if hasattr(value, "read"):
        return value.read()
    if hasattr(value, "type") and hasattr(value.type, "attributes"):
        if value.type.iscollection:
            return [plain(v) for v in value.aslist()]
        return {a.name: plain(getattr(value, a.name)) for a in value.type.attributes}
    return value


def wait_until_ready(seconds: int = 300) -> None:
    for dsn in (SOURCE, SCRATCH):
        deadline = time.monotonic() + seconds
        while True:
            try:
                print(Server(dsn).version)
                break
            except Exception:
                if time.monotonic() > deadline:
                    raise
                time.sleep(2)


if __name__ == "__main__":
    wait_until_ready()
