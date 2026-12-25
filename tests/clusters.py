"""Throw-away PostgreSQL servers for the integration tests.

The tests start two real servers, one to back up and one as the scratch server. They need the
server programs (initdb, postgres) and an ordinary user, because PostgreSQL refuses root.
Set BACKUP_GUARD_TEST_PGBIN to choose a version; otherwise the newest one found is used.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
from pathlib import Path

import psycopg

PASSWORD = "test-only-password"


def find_bin() -> Path | None:
    if os.environ.get("BACKUP_GUARD_TEST_PGBIN"):
        return Path(os.environ["BACKUP_GUARD_TEST_PGBIN"])
    found = sorted(
        Path("/usr/lib/postgresql").glob("*/bin/initdb"), key=lambda p: float(p.parts[-3])
    )
    if found:
        return found[-1].parent
    on_path = shutil.which("initdb")
    return Path(on_path).resolve().parent if on_path else None


def why_not() -> str | None:
    if os.geteuid() == 0:
        return "PostgreSQL does not run as root"
    if find_bin() is None:
        return "no PostgreSQL server programs found"
    return None


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Cluster:
    def __init__(self, root: Path, name: str, *settings: str, initdb: tuple[str, ...] = ()):
        self.bin = find_bin()
        self.root = root / name
        self.root.mkdir()
        self.data = self.root / "data"
        self.port = free_port()
        self.log = self.root / "log"
        pwfile = self.root / "pw"
        pwfile.write_text(PASSWORD)
        self._run(
            "initdb",
            *("-D", str(self.data), "-U", "postgres", "--auth=scram-sha-256"),
            *(f"--pwfile={pwfile}", "--encoding=UTF8", "--locale=C.UTF-8", "--no-sync", *initdb),
        )
        with (self.data / "postgresql.conf").open("a") as conf:
            conf.write(
                f"port={self.port}\nlisten_addresses='127.0.0.1'\nfsync=off\n"
                f"unix_socket_directories=''\nwal_level=logical\nmax_prepared_transactions=5\n"
                + "".join(f"{line}\n" for line in settings)
            )
        self.start()

    def _run(self, tool: str, *args: str) -> str:
        done = subprocess.run(
            [str(self.bin / tool), *args],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
        )
        assert done.returncode == 0, done.stdout
        return done.stdout

    def start(self) -> None:
        # No pipes here: the server would keep them open and the call would never return.
        subprocess.run(
            [self.bin / "pg_ctl", "-D", self.data, "-w", "-l", self.log, "start"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=True,
        )

    def stop(self) -> None:
        self._run("pg_ctl", "-D", str(self.data), "-m", "immediate", "-w", "stop")

    @property
    def dsn(self) -> str:
        return f"host=127.0.0.1 port={self.port} user=postgres password={PASSWORD} dbname=postgres"

    def connect(self, dbname: str = "postgres", user: str = "postgres", **kwargs):
        dsn = self.dsn.replace("user=postgres", f"user={user}")
        return psycopg.connect(dsn, dbname=dbname, autocommit=True, **kwargs)

    def databases(self) -> set[str]:
        with self.connect() as conn:
            return {r[0] for r in conn.execute("select datname from pg_database")}
