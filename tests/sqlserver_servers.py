"""The SQL Servers for the integration tests.

The tests need two servers that hold nothing of value, one to back up and one as the scratch
server. They create and drop databases and logins there. The scratch server has to be of the
same version or a newer one. For example:

    export BACKUP_GUARD_TEST_MSSQL_SOURCE='host=... user=sa password=... server_dir=/share
      local_dir=/tmp/share'
    export BACKUP_GUARD_TEST_MSSQL_SCRATCH='host=...'
"""

from __future__ import annotations

import os
import time
from contextlib import contextmanager

from backup_guard.sqlserver import SQLServer
from backup_guard.sqlservertools import Endpoint, quote, target_endpoint, text

SOURCE = os.environ.get("BACKUP_GUARD_TEST_MSSQL_SOURCE")
SCRATCH = os.environ.get("BACKUP_GUARD_TEST_MSSQL_SCRATCH")
LOGIN_PASSWORD = "T3st#only_passw0rd"


def why_not() -> str | None:
    if SOURCE and SCRATCH:
        return None
    return "BACKUP_GUARD_TEST_MSSQL_SOURCE and BACKUP_GUARD_TEST_MSSQL_SCRATCH are not set"


class Server:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self.endpoint: Endpoint = target_endpoint(dsn)
        self.major = SQLServer().version(self.endpoint)[0][0]

    @contextmanager
    def connect(self, database: str = "master"):
        with self.endpoint.connect(database) as conn:
            yield conn

    def run(self, *statements: str, db: str = "master") -> None:
        with self.connect(db) as conn:
            for statement in statements:
                conn.query(statement)

    def query(self, sql: str, db: str = "master") -> list[tuple]:
        with self.connect(db) as conn:
            return conn.query(sql)

    def databases(self) -> set[str]:
        return {r[0] for r in self.query("select name from sys.databases")}

    def contents(self, db: str) -> dict[str, list]:
        """Every row of every table, as text."""
        tables = self.query(
            "select quotename(schema_name(schema_id)) + '.' + quotename(name) from sys.tables"
            " where is_ms_shipped = 0",
            db,
        )
        return {
            t: self.query(f"select * from {t} for xml auto, binary base64", db) for (t,) in tables
        }

    def drop(self, *names: str) -> None:
        for name in names:
            SQLServer().drop_database(self.endpoint, name)
            self.run(f"if suser_id({text(name)}) is not null drop login {quote(name)}")


def wait_until_ready(seconds: int = 300) -> None:
    for dsn in (SOURCE, SCRATCH):
        deadline = time.monotonic() + seconds
        while True:
            try:
                print(Server(dsn).major)
                break
            except Exception:
                if time.monotonic() > deadline:
                    raise
                time.sleep(2)


if __name__ == "__main__":
    wait_until_ready()
