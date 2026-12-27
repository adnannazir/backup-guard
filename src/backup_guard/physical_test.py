"""Restore test for physical backups: unpack the cluster, start it, and look inside.

1. Unpack into a private folder, comparing every file with PostgreSQL's backup_manifest.
2. Run pg_verifybackup, which also reads the WAL.
3. Start a temporary server on the copy. It listens on a private socket only, with its own
   configuration, so it cannot archive WAL, replicate, run background jobs or reach the
   original tablespaces.
4. Connect to every database, read the tables' sizes, run the SQL checks from the config.
5. Stop it and, when the cluster uses data checksums, check every page with pg_checksums.
6. Delete the copy.

The server programs of the same major version must be installed where backup-guard runs.
"""

from __future__ import annotations

import hashlib
import logging
import os
import shlex
import shutil
import tempfile
import time
from functools import partial
from pathlib import Path
from typing import Any

import psycopg
from psycopg.conninfo import make_conninfo

from .config import Config, PhysicalTestConfig
from .durations import human_size, parse_duration
from .incremental import read_chain, room_needed, unpack_any
from .manifest import Run, iso, utcnow
from .mysql_server import stop_leftover
from .pgtools import Endpoint, lift_limits, list_tables, tool_major_version
from .physical import ArchiveError, point_tablespaces, tablespace_oid
from .recovery import own_tablespaces
from .restore_test import RestoreTestError, _check, log_checks, run_sql_checks
from .secrets import mask
from .tools import ToolError, is_program, run_tool
from .wal import WalError

log = logging.getLogger(__name__)

SERVER_TOOLS = (
    "postgres",
    "pg_ctl",
    "pg_verifybackup",
    "pg_checksums",
    "pg_controldata",
    "pg_waldump",
)
_PORT = "5432"  # only names the socket file; nothing listens on the network
COPY_PREFIX = ".physical-test-"

# Everything that could make the copy act on the outside world is off.
_SERVER_CONF = """
listen_addresses = ''
unix_socket_directories = '{socket_dir}'
unix_socket_permissions = 0700
port = {port}
hba_file = '{hba}'
ident_file = '{ident}'
archive_mode = off
restore_command = ''
primary_conninfo = ''
shared_preload_libraries = ''
session_preload_libraries = ''
local_preload_libraries = ''
max_logical_replication_workers = 0
max_worker_processes = 4
max_wal_senders = 0
wal_level = replica
max_connections = 20
max_prepared_transactions = {prepared}
max_locks_per_transaction = 256
autovacuum = off
fsync = off
full_page_writes = off
restart_after_crash = off
ssl = off
logging_collector = off
log_destination = 'stderr'
lc_messages = 'C'
"""


def program_folders(major: int, configured: Path | None = None) -> list[Path]:
    """Where the programs of this major version may be."""
    if configured:
        return [configured]
    return [
        Path(f"/usr/lib/postgresql/{major}/bin"),
        Path(f"/usr/pgsql-{major}/bin"),
        Path(f"/opt/homebrew/opt/postgresql@{major}/bin"),
        *(Path(p) for p in os.environ.get("PATH", "").split(os.pathsep) if p),
    ]


def find_bin_dir(major: int, configured: Path | None = None) -> Path:
    """The folder with the server programs of this major version."""
    for folder in program_folders(major, configured):
        if all(is_program(folder / tool) for tool in SERVER_TOOLS):
            if tool_major_version(str(folder / "postgres")) == major:
                return folder
    where = str(configured) if configured else "the usual folders or on PATH"
    raise RestoreTestError(
        f"PostgreSQL {major} server programs ({', '.join(SERVER_TOOLS)}) not found in {where}"
    )


def check_can_run() -> None:
    if os.geteuid() == 0:
        raise RestoreTestError(
            "PostgreSQL does not start as root; run backup-guard as a user such as postgres"
        )


def copy_prefix(storage: Path) -> str:
    """Copies of several backup-guards may share a work_dir, and each removes only its own."""
    return f"{COPY_PREFIX}{hashlib.sha256(str(storage.resolve()).encode()).hexdigest()[:8]}-"


def remove_leftovers(work_dir: Path, storage: Path) -> None:
    """Delete copies left by a test that was killed. The caller holds the storage lock."""
    prefix = COPY_PREFIX if work_dir == storage else copy_prefix(storage)
    for path in work_dir.glob(f"{prefix}*"):
        if path.is_dir() and not path.is_symlink():
            stop_leftover(path)
            shutil.rmtree(path, ignore_errors=True)


class TemporaryServer:
    def __init__(self, bin_dir: Path, data: Path, conf: Path, root: Path, start_timeout: float):
        self.bin_dir, self.data, self.conf = bin_dir, data, conf
        self.log_file = root / "server.log"
        self.start_timeout = start_timeout

    def _ctl(self, *args: str, timeout: float) -> None:
        run_tool(
            [str(self.bin_dir / "pg_ctl"), "-D", str(self.data), "-w", *args],
            Endpoint(conninfo=""),
            stdout=None,
            timeout=timeout,
        )

    def __enter__(self) -> TemporaryServer:
        seconds = str(int(self.start_timeout))
        options = f"-c config_file={shlex.quote(str(self.conf))}"
        try:
            self._ctl(
                *("-t", seconds, "-l", str(self.log_file), "-o", options, "start"),
                timeout=self.start_timeout + 60,
            )
        except ToolError as exc:
            self.__exit__(None, None, None)
            raise ToolError(f"the copy did not start: {self.last_words() or exc}") from exc
        return self

    def __exit__(self, *_exc) -> None:
        if not (self.data / "postmaster.pid").exists():
            return
        for mode in ("fast", "immediate"):
            try:
                self._ctl("-m", mode, "-t", "300", "stop", timeout=330)
                return
            except ToolError as exc:
                log.warning("stopping the temporary server (%s): %s", mode, exc)

    def wait_until_open(self, endpoint: Endpoint) -> None:
        """Wait for the end of recovery. pg_ctl is content as soon as it has begun."""
        deadline = time.monotonic() + self.start_timeout
        while True:
            try:
                endpoint.connect().close()
                return
            except psycopg.OperationalError as exc:
                if not (self.data / "postmaster.pid").exists():
                    raise ToolError(f"recovery failed: {self.last_words() or exc}") from exc
                if time.monotonic() > deadline:
                    raise ToolError("recovery took too long (restore_test.timeout)") from exc
            time.sleep(0.2)

    def last_words(self) -> str:
        try:
            lines = self.log_file.read_text(errors="replace").splitlines()
        except OSError:
            return ""
        serious = [ln for ln in lines if any(w in ln for w in ("FATAL", "PANIC", "ERROR"))]
        return mask(" | ".join((serious or lines)[-4:]))[-800:]


def _prepared_transactions(bin_dir: Path, data: Path) -> int:
    """Recovery refuses a lower max_prepared_transactions than the original server had."""
    out = run_tool([str(bin_dir / "pg_controldata"), "-D", str(data)], Endpoint(conninfo=""))
    for line in out.splitlines():
        if line.startswith("max_prepared_xacts setting:"):
            return int(line.rsplit(":", 1)[1])
    return 0


def isolate(root: Path, data: Path, socket_dir: Path, bin_dir: Path) -> Path:
    """Give the copy a configuration of its own. Returns the config file."""
    for name in ("standby.signal", "recovery.signal", "postmaster.pid", "postmaster.opts"):
        (data / name).unlink(missing_ok=True)
    # Read after every other file, so settings of the original server would come back from here.
    (data / "postgresql.auto.conf").write_text("")
    hba, ident, conf = root / "hba.conf", root / "ident.conf", root / "server.conf"
    hba.write_text("local all all trust\n")  # the socket folder is private to this user
    ident.write_text("")
    conf.write_text(
        _SERVER_CONF.format(
            socket_dir=socket_dir,
            port=_PORT,
            hba=hba,
            ident=ident,
            prepared=_prepared_transactions(bin_dir, data),
        )
    )
    return conf


def find_superuser(socket_dir: Path, login: str) -> str:
    """The backup user may see too little; the copy accepts any role over its socket."""
    with copy_endpoint(socket_dir, login).connect() as conn:
        row = conn.execute(
            "select rolname from pg_roles where rolsuper and rolcanlogin order by oid limit 1"
        ).fetchone()
    return row[0] if row else login


def _fetch_one(database: Endpoint, sql: str):
    with database.connect() as conn:
        return conn.execute(sql).fetchone()


def copy_endpoint(socket_dir: Path, user: str, dbname: str = "template1") -> Endpoint:
    info = make_conninfo(
        "", host=str(socket_dir), port=_PORT, user=user, dbname=dbname, sslmode="disable"
    )
    return Endpoint(info, password="")


def _look_inside(
    run: Run, socket_dir: Path, login: str, rt: PhysicalTestConfig
) -> list[dict[str, Any]]:
    user = find_superuser(socket_dir, login)
    with copy_endpoint(socket_dir, user).connect() as conn:
        found = [
            row[0]
            for row in conn.execute(
                "select datname from pg_database where datallowconn and not datistemplate"
            )
        ]
    results = []
    # Databases created during the backup may be extra; those listed before it must be there.
    for name in sorted(set(run.data.get("databases", [])) | set(found)):
        checks = []
        if name not in found:
            checks.append(_check("database", False, "missing from the copy"))
        else:
            try:
                where = copy_endpoint(socket_dir, user, name)
                with where.connect() as conn:
                    lift_limits(conn)
                    tables = list_tables(conn)
                    size = conn.execute("select pg_database_size(current_database())").fetchone()[0]
                detail = f"{len(tables)} tables, {human_size(size)}"
                checks.append(_check("opens", True, detail))
                checks += run_sql_checks(partial(_fetch_one, where), name, rt.checks)
            except Exception as exc:
                checks.append(_check("opens", False, mask(str(exc)).strip()))
        results.append({"database": name, "ok": all(c["ok"] for c in checks), "checks": checks})
    for name in sorted({c.database for c in rt.checks} - {r["database"] for r in results}):
        missing = _check("SQL checks", False, "this database is not in the backup")
        results.append({"database": name, "ok": False, "checks": [missing]})
    return results


def _data_checksums_on(bin_dir: Path, data: Path) -> bool:
    out = run_tool([str(bin_dir / "pg_controldata"), "-D", str(data)], Endpoint(conninfo=""))
    for line in out.splitlines():
        if line.startswith("Data page checksum version:"):
            return line.rsplit(":", 1)[1].strip() != "0"
    return False


def _test_copy(
    cfg: Config, run: Run, root: Path, bin_dir: Path, databases: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Appends to `databases`; returns the checks about the cluster as a whole."""
    rt = cfg.physical.restore_test
    limit = parse_duration(rt.timeout).total_seconds()
    offline = Endpoint(conninfo="")
    checks: list[dict[str, Any]] = []
    data = root / "data"
    tablespaces = {
        tablespace_oid(e): root / f"tablespace-{tablespace_oid(e)}"
        for e in run.files
        if e.get("kind") == "tablespace"
    }
    # A short path: socket names are limited to about 100 characters.
    socket_dir = Path(tempfile.mkdtemp(prefix="pgg-"))
    try:
        files = unpack_any(
            run, data, tablespaces, bin_dir=bin_dir, work_dir=root, sync=False, timeout=limit
        )
        detail = f"{files} files, {human_size(_unpacked_size(run))}, all match"
        if run.parent_id:
            detail = f"{files} files, put together from {len(read_chain(run))} backups, all match"
        checks.append(_check("files", True, detail))
        run_tool([str(bin_dir / "pg_verifybackup"), str(data)], offline, timeout=limit)
        checks.append(_check("pg_verifybackup", True, "files and WAL are good"))
        if own := own_tablespaces(run, data, bin_dir / "pg_waldump"):
            raise ArchiveError(
                f"a tablespace in {own[0]} was created while the backup was made, and the copy "
                "would use that folder of the original server; take a new backup"
            )

        point_tablespaces(data, tablespaces)
        conf = isolate(root, data, socket_dir, bin_dir)
        t0 = time.monotonic()
        start_limit = parse_duration(rt.start_timeout).total_seconds()
        with TemporaryServer(bin_dir, data, conf, root, start_limit):
            took = time.monotonic() - t0
            checks.append(_check("starts", True, f"recovered in {took:.1f}s"))
            databases += _look_inside(run, socket_dir, cfg.source.user, rt)

        if _data_checksums_on(bin_dir, data):
            tool = str(bin_dir / "pg_checksums")
            run_tool([tool, "--check", "-D", str(data)], offline, timeout=limit)
            checks.append(_check("page checksums", True, "every page is good"))
        else:
            checks.append(_check("page checksums", True, "off on this server, not checked"))
    except (ArchiveError, ToolError, WalError, OSError) as exc:
        checks.append(_check("restore", False, mask(str(exc)).strip()[-800:]))
    finally:
        shutil.rmtree(socket_dir, ignore_errors=True)
    return checks


def _unpacked_size(run: Run) -> int:
    return int(run.data.get("cluster_bytes", 0))


def run_physical_test(cfg: Config, run: Run) -> dict[str, Any]:
    if cfg.physical is None:
        raise RestoreTestError("physical is not configured")
    if run.data.get("engine") in ("mysql", "mariadb"):
        from .mysql_physical_test import run_copy_test

        return run_copy_test(cfg, run)
    rt = cfg.physical.restore_test
    check_can_run()
    major = run.data.get("server_major")
    if not major:
        raise RestoreTestError(f"run {run.run_id} does not say which PostgreSQL it came from")
    bin_dir = find_bin_dir(int(major), rt.bin_dir)

    work = rt.work_dir or cfg.backup.storage
    work.mkdir(mode=0o700, parents=True, exist_ok=True)
    remove_leftovers(work, cfg.backup.storage)
    # WAL and what recovery writes come on top of the unpacked files.
    need = int(room_needed(run) * 1.1) + 64 * 1024**2
    free = shutil.disk_usage(work).free
    if free < need:
        raise RestoreTestError(
            f"unpacking needs {human_size(need)} in {work}, {human_size(free)} is free"
        )

    started = utcnow()
    log.info("restore test of physical backup %s in %s", run.run_id, work)
    root = Path(tempfile.mkdtemp(prefix=copy_prefix(cfg.backup.storage), dir=work))
    databases: list[dict[str, Any]] = []
    try:
        cluster = _test_copy(cfg, run, root, bin_dir, databases)
    finally:
        shutil.rmtree(root, ignore_errors=True)
    databases.insert(
        0,
        {"database": "whole cluster", "ok": all(c["ok"] for c in cluster), "checks": cluster},
    )
    log_checks(databases)
    result = {
        "run_id": run.run_id,
        "type": run.type,
        "source": run.data.get("source"),
        "started_at": iso(started),
        "finished_at": iso(utcnow()),
        "duration_s": round((utcnow() - started).total_seconds(), 1),
        "target": f"temporary PostgreSQL {major}",
        "ok": all(d["ok"] for d in databases),
        "databases": databases,
    }
    log.info(
        "restore test of %s: %s in %.1fs",
        run.run_id,
        "passed" if result["ok"] else "FAILED",
        result["duration_s"],
    )
    return result
