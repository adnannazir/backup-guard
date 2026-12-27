"""The MySQL or MariaDB servers for the integration tests.

The tests need two servers that hold nothing of value, one to back up and one as the scratch
server, and the client programs of the same version on the PATH. For example:

    export BACKUP_GUARD_TEST_MYSQL_SOURCE='host=127.0.0.1 port=3307 user=root password=...'
    export BACKUP_GUARD_TEST_MYSQL_SCRATCH='host=127.0.0.1 port=3308 user=root password=...'
"""

from __future__ import annotations

import os
import re
import time
from contextlib import contextmanager

from backup_guard.mysqltools import Endpoint, query, quote, target_endpoint

SOURCE = os.environ.get("BACKUP_GUARD_TEST_MYSQL_SOURCE")
SCRATCH = os.environ.get("BACKUP_GUARD_TEST_MYSQL_SCRATCH")
USER_PASSWORD = 'T3st "only"\\pass#w0rd'


def why_not() -> str | None:
    if SOURCE and SCRATCH:
        return None
    return "BACKUP_GUARD_TEST_MYSQL_SOURCE and BACKUP_GUARD_TEST_MYSQL_SCRATCH are not set"


def count_to(last: int) -> str:
    """A query for the numbers from 1 on, up to 9999. MySQL before 8.0 knows no better way."""
    digits = " union all ".join(f"select {n} as d" for n in range(10))
    tables = ", ".join(f"({digits}) as d{n}" for n in range(4))
    number = "d0.d + 10 * d1.d + 100 * d2.d + 1000 * d3.d"
    return f"(select {number} as n from {tables} where {number} between 1 and {last})"


# What MySQL before 5.6 and before 5.7 cannot do, and what does nearly the same.
_BEFORE_5_7 = [(r" generated always as \(qty \* 2\) stored", ""), (r"\bj json\b", "j text")]
_BEFORE_5_6 = [
    (r"\b(datetime|timestamp|current_timestamp|now)\([36]\)", r"\1"),
    (r"\bdatetime default now", "timestamp default now"),
    (r"\bnow default", "now() default"),
    (r"st_geomfromtext", "geomfromtext"),
    (r"select now as", "select now() as"),
]


class Server:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self.endpoint: Endpoint = target_endpoint(dsn)
        with self.endpoint.connect() as conn:
            self.version = query(conn, "select version()")[0][0]
        self.mariadb = "MariaDB" in self.version
        self.endpoint = target_endpoint(dsn, mariadb=self.mariadb)
        self.engine = "mariadb" if self.mariadb else "mysql"
        self.number = tuple(int(n) for n in self.version.split("-")[0].split(".")[:2])

    def adapt(self, statement: str) -> str:
        """The statement as an old server understands it."""
        changes = [] if self.mariadb or self.number >= (5, 7) else [*_BEFORE_5_7]
        changes += [] if self.mariadb or self.number >= (5, 6) else _BEFORE_5_6
        for pattern, text in changes:
            statement = re.sub(pattern, text, statement)
        return statement

    @contextmanager
    def connect(self, database: str | None = None):
        with self.endpoint.connect(database) as conn:
            yield conn

    def run(self, *statements: str, database: str | None = None) -> list[tuple]:
        """Run some statements and return the rows of the last one."""
        rows: list[tuple] = []
        with self.connect(database) as conn:
            for statement in statements:
                rows = query(conn, self.adapt(statement))
        return rows

    def databases(self) -> set[str]:
        return {row[0] for row in self.run("show databases")}

    def drop(self, *names: str) -> None:
        self.run(*(f"drop database if exists {quote(name)}" for name in names))

    def contents(self, database: str) -> dict[str, list]:
        """Every row of every table, to compare two databases."""
        found = {}
        for (table,) in self.run(
            "select table_name from information_schema.tables where table_schema = "
            f"'{database}' and table_type in ('BASE TABLE', 'SYSTEM VERSIONED')"
        ):
            found[table] = sorted(
                self.run(f"select * from {quote(table)}", database=database), key=repr
            )
        return found


def wait_until_ready(seconds: int = 120) -> None:
    for dsn in (SOURCE, SCRATCH):
        deadline = time.monotonic() + seconds
        while True:
            try:
                print(Server(dsn).version)
                break
            except Exception:
                if time.monotonic() > deadline:
                    raise
                time.sleep(1)


if __name__ == "__main__":
    wait_until_ready()
