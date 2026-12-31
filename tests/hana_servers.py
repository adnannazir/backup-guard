"""The SAP HANA system for the integration tests.

One system is enough, because a restore test creates a tenant of its own. The tests create and
drop tenants there, so it must hold nothing of value. For example:

    export BACKUP_GUARD_TEST_HANA='host=... port=39017 user=SYSTEM password=... server_dir=/share
      local_dir=/tmp/share'
"""

from __future__ import annotations

import os
import time
from contextlib import contextmanager
from dataclasses import replace

from backup_guard.hana import Hana
from backup_guard.hanatools import Endpoint, target_endpoint

SYSTEM = os.environ.get("BACKUP_GUARD_TEST_HANA")
PASSWORD = "T3st0nlyPassw0rd"


def why_not() -> str | None:
    return None if SYSTEM else "BACKUP_GUARD_TEST_HANA is not set"


class System:
    def __init__(self, dsn: str) -> None:
        self.dsn = dsn
        self.endpoint: Endpoint = target_endpoint(dsn)

    @contextmanager
    def connect(self, tenant: str | None = None, user: str = "SYSTEM", password: str = PASSWORD):
        end = self.endpoint
        with end.tenant(tenant, user, password) if tenant else end.connect() as conn:
            yield conn

    def run(self, *statements: str, tenant: str | None = None, user: str = "SYSTEM") -> None:
        with self.connect(tenant, user) as conn:
            for statement in statements:
                conn.query(statement)

    def query(self, sql: str, tenant: str | None = None, user: str = "SYSTEM") -> list[tuple]:
        with self.connect(tenant, user) as conn:
            return [tuple(str(v) for v in row) for row in conn.query(sql)]

    def create(self, tenant: str) -> None:
        self.run(f'create database {tenant} system user password "{PASSWORD}"')

    def tenants(self) -> set[str]:
        return {r[0] for r in self.query("select database_name from m_databases")}

    def drop(self, *names: str) -> None:
        for name in names:
            Hana().drop_database(self.endpoint, name)

    def inside(self, tenant_password: str = PASSWORD) -> Endpoint:
        return replace(self.endpoint, tenant_password=tenant_password)


def wait_until_ready(seconds: int = 900) -> None:
    deadline = time.monotonic() + seconds
    while True:
        try:
            System(SYSTEM).query("select 1 from dummy")
            return
        except Exception:
            if time.monotonic() > deadline:
                raise
            time.sleep(5)


if __name__ == "__main__":
    wait_until_ready()
