"""Physical backups of MySQL and MariaDB: the files of the whole server, ready to be started.

MySQL has the clone plugin. A server without any data, started here for this purpose only, asks
the source for a copy of itself, over the same port that every client uses.

MariaDB has mariadb-backup, which reads the files of the server. So it has to run where they are,
or with that folder mounted. It then brings the copy into a consistent state.

What a run holds is the same for both:

    data.tar.gz        the data directory

A server of the same version that is started on it has all databases, accounts and settings that
are kept in tables, as they were at the end of the backup. Each copy is started once, before the
run is finished: that shows that it can be, and tells its position in the binary log.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import logging
import os
import re
import shutil
import stat
import subprocess
import tarfile
import tempfile
import threading
import time
import zlib
from collections import deque
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from datetime import timedelta
from fnmatch import fnmatchcase
from pathlib import Path
from typing import IO, Any

from .backup import (
    BackupError,
    abandon_run,
    check_free_space,
    finish_run,
    prepare_storage,
    record_file,
    start_run,
)
from .binlog import BinlogError, Mark, Position
from .binlog_stream import created, look_at
from .config import Config
from .crypto import is_sealed, open_file
from .durations import human_size, parse_duration
from .manifest import Run, iso, sha256_file
from .mysql import _TABLE_TYPES, _grants, explain, mysql_errors, rights_everywhere
from .mysql_moment import user_databases
from .mysql_server import (
    LAYOUT,
    LocalServer,
    Program,
    find_server,
    not_as_root,
    numbers,
)
from .mysqltools import (
    SYSTEM_DATABASES,
    Endpoint,
    _program_env,
    older,
    program,
    query,
    quote,
    source_endpoint,
    utc_now,
)
from .physical import ArchiveError, _private, _safe_member
from .physical_test import copy_prefix, remove_leftovers
from .secrets import mask
from .tools import ToolError, find_tool

log = logging.getLogger(__name__)

_CHUNK = 1024 * 1024
_BLOCK = 8 * _CHUNK
_THREADS = min(8, os.cpu_count() or 1)

# What a server leaves behind while it runs, and what must not be there twice.
_NOT_COPIED = {"auto.cnf", "ibtmp1", "ibtmp2", "mysqld-auto.cnf"}
_NOT_COPIED_FOLDERS = {"#innodb_temp"}
# Tables of these engines have no rows of their own that could be lost.
_KEEPS_NO_ROWS = ("InnoDB", "MEMORY", "BLACKHOLE", "FEDERATED", "MRG_MYISAM", "PERFORMANCE_SCHEMA")

_ELSEWHERE = {
    # A table or a tablespace that has a folder of its own. The copy would point there as well.
    # Undo logs may be elsewhere, because a copy has them in its data directory.
    False: "select file_name from information_schema.files where file_name like '/%%'"
    " and tablespace_name not like 'innodb\\_undo\\_%%' limit 1",
    True: "select filename from information_schema.innodb_sys_tablespaces"
    " where filename like '/%%' and name not like 'innodb\\_%%' limit 1",
}
# The same for the other engines of MariaDB. Its backup program leaves the rows of these out.
_ELSEWHERE_TOO = (
    "select concat(table_schema, '.', table_name) from information_schema.tables"
    " where create_options like '%% DIRECTORY=%%' limit 1"
)
_ENCRYPTED = {
    False: "select name from information_schema.innodb_tablespaces where encryption = 'Y' limit 1",
    True: "select name from information_schema.innodb_tablespaces_encryption"
    " where min_key_version > 0 limit 1",
}
_ROWS_MISSING = (
    "select table_schema, table_name, engine from information_schema.tables"
    " where table_type in %s and table_schema not in %s and engine not in %s order by 1, 2"
)
_SIZE = {
    False: "select sum(file_size) from information_schema.innodb_tablespaces",
    True: "select sum(file_size) from information_schema.innodb_sys_tablespaces",
}

_OTHER_SIZE = (
    "select sum(data_length + index_length) from information_schema.tables where engine <> 'InnoDB'"
)


# ----------------------------------------------------------------------------- the archive


class PackedFile(io.RawIOBase):
    """Writes gzip with several processors. The result is an ordinary .gz file."""

    def __init__(self, out: IO[bytes], level: int) -> None:
        self._out, self._level = out, level
        self._block = bytearray()
        self._pool = ThreadPoolExecutor(_THREADS)
        self._waiting: deque[Future[bytes]] = deque()

    def writable(self) -> bool:
        return True

    def write(self, data: Any) -> int:
        self._block += data
        while len(self._block) >= _BLOCK:
            self._send(bytes(self._block[:_BLOCK]))
            del self._block[:_BLOCK]
        return len(data)

    def _send(self, block: bytes) -> None:
        if not self._level:
            self._out.write(block)
            return
        self._waiting.append(self._pool.submit(gzip.compress, block, self._level, mtime=0))
        while len(self._waiting) > 2 * _THREADS:
            self._out.write(self._waiting.popleft().result())

    def close(self) -> None:
        if self.closed:
            return
        try:
            if self._block:
                self._send(bytes(self._block))
            while self._waiting:
                self._out.write(self._waiting.popleft().result())
        finally:
            self._pool.shutdown(cancel_futures=True)
            super().close()


def pack(folder: Path, out: Path, level: int) -> tuple[int, int]:
    """Write a data directory to an archive. Returns (files, bytes)."""
    files = size = 0

    def failed(exc: OSError) -> None:
        raise exc

    with (
        out.open("xb") as raw,
        PackedFile(raw, level) as packed,
        tarfile.open(fileobj=packed, mode="w|", format=tarfile.PAX_FORMAT, bufsize=_CHUNK) as tar,
    ):
        for where, folders, names in os.walk(folder, onerror=failed):
            here = Path(where)
            folders[:] = sorted(set(folders) - _NOT_COPIED_FOLDERS)
            for name in (*folders, *sorted(set(names) - _NOT_COPIED)):
                path = here / name
                status = path.lstat()
                entry = tarfile.TarInfo(str(path.relative_to(folder)))
                entry.mtime = int(status.st_mtime)
                if stat.S_ISDIR(status.st_mode):
                    entry.type, entry.mode = tarfile.DIRTYPE, 0o700
                    tar.addfile(entry)
                elif not stat.S_ISREG(status.st_mode) or path.suffix == ".isl":
                    raise ArchiveError(
                        f"{entry.name} points to a place outside the data directory, which is not "
                        "supported"
                    )
                else:
                    entry.size, entry.mode = status.st_size, 0o600
                    with path.open("rb") as fh:
                        tar.addfile(entry, fh)
                    files += 1
                    size += status.st_size
    return files, size


class _Hashed(io.RawIOBase):
    """A file that is hashed while it is read."""

    def __init__(self, fh: IO[bytes]) -> None:
        self._fh = fh
        self.digest = hashlib.sha256()

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        count = self._fh.readinto(buffer)
        self.digest.update(memoryview(buffer)[:count])
        return count


def _archive(run: Run) -> dict[str, Any]:
    found = [entry for entry in run.files if entry.get("kind") == "data"]
    if len(found) != 1:
        raise ArchiveError("the run lacks its archive of the data directory")
    return found[0]


def read_copy(
    run: Run,
    on_file: Callable[[str, IO[bytes]], None] | None = None,
    on_folder: Callable[[str], None] | None = None,
) -> int:
    """Read the archive to its end and compare it with the manifest. Returns the files in it."""
    entry = _archive(run)
    path = run.path / entry["name"]
    files = size = 0
    try:
        with open_file(path) as fh:
            hashed = _Hashed(fh)
            source = io.BufferedReader(hashed, _CHUNK)
            packed = source.peek(2)[:2] == b"\x1f\x8b"
            raw = gzip.GzipFile(fileobj=source) if packed else source
            with tarfile.open(fileobj=raw, mode="r|", bufsize=_CHUNK) as tar:
                for member in tar:
                    name = _safe_member(member.name)
                    if member.isreg():
                        files += 1
                        size += member.size
                        if on_file:
                            on_file(name, tar.extractfile(member))
                    elif not member.isdir():
                        raise ArchiveError(f"{path.name}: unexpected entry {member.name!r}")
                    elif on_folder:
                        on_folder(name)
            while raw.read(_CHUNK):
                pass
            while source.read(_CHUNK):
                pass
    except (tarfile.TarError, EOFError, zlib.error, OSError) as exc:
        raise ArchiveError(f"{path.name}: damaged archive: {exc}") from exc
    expected = entry.get("plain") if is_sealed(path) else entry
    if hashed.digest.hexdigest() != (expected or {}).get("sha256"):
        raise ArchiveError(f"{path.name}: checksum does not match (file changed or corrupted)")
    expected = (run.data.get("cluster_files"), run.data.get("cluster_bytes"))
    if (files, size) != expected:
        raise ArchiveError(
            f"{path.name}: {files} files with {size} bytes instead of {expected[0]} with "
            f"{expected[1]}"
        )
    return files


def copy_problem(run: Run) -> str | None:
    """For verify: None when the whole archive can be read and is complete."""
    try:
        read_copy(run)
    except ArchiveError as exc:
        return str(exc)
    return None


def unpack_copy(run: Run, data: Path) -> int:
    """Write the data directory to an empty folder. Returns the number of files."""
    data.mkdir(mode=0o700, parents=True, exist_ok=True)
    if any(data.iterdir()):
        raise ArchiveError(f"{data} is not empty")
    data.chmod(0o700)

    def on_folder(name: str) -> None:
        (data / name).mkdir(mode=0o700, parents=True, exist_ok=True)

    def on_file(name: str, stream: IO[bytes]) -> None:
        path = data / name
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            with open(path, "xb", opener=_private) as out:
                shutil.copyfileobj(stream, out, _CHUNK)
        except FileExistsError as exc:
            raise ArchiveError(f"the archive holds a file twice: {name}") from exc
        except OSError as exc:
            if exc.errno is None:  # from gzip: the archive is damaged
                raise
            raise ArchiveError(f"cannot write {path}: {exc.strerror}") from exc

    return read_copy(run, on_file, on_folder)


# ----------------------------------------------------------------------------- facts about a run

_ALLOWED = {
    "innodb_page_size": r"\d{4,5}",
    "innodb_data_file_path": r"[\w.-]+:\d+[KMG]?(?:[:;][\w.-]+)*",  # names, but no folders
    "lower_case_table_names": r"[012]",
    "innodb_undo_tablespaces": r"\d{1,3}",
}


def checked(settings: dict[str, Any]) -> dict[str, str]:
    """They become options of a server that we start, so nothing else may pass."""
    settings = {name: str(value) for name, value in settings.items()}
    for name, value in settings.items():
        if name not in _ALLOWED or not re.fullmatch(_ALLOWED[name], value, re.ASCII):
            raise ToolError(f"a server with {name} = {value} is not supported")
    return settings


def layout(run: Run) -> dict[str, str]:
    """The settings that the files of this copy need."""
    return checked(run.data.get("server_settings") or {})


def program_for(run: Run, bin_dir: Path | None = None) -> Program:
    not_as_root()
    version = run.data.get("server_version")
    if not version:
        raise ToolError(f"run {run.run_id} does not say which server it came from")
    return find_server(run.data.get("engine") == "mariadb", version, bin_dir)


# ----------------------------------------------------------------------------- the temporary folder


def work_folder(cfg: Config) -> Path:
    return cfg.physical.restore_test.work_dir or cfg.backup.storage


@contextmanager
def temporary_folder(cfg: Config, need: int) -> Iterator[Path]:
    work, storage = work_folder(cfg), cfg.backup.storage
    work.mkdir(mode=0o700, parents=True, exist_ok=True)
    remove_leftovers(work, storage)
    free = shutil.disk_usage(work).free
    if free < need:
        raise ToolError(
            f"a copy of the server needs {human_size(need)} in {work}, {human_size(free)} is free"
        )
    root = Path(tempfile.mkdtemp(prefix=copy_prefix(storage), dir=work))
    try:
        yield root
    finally:
        shutil.rmtree(root, ignore_errors=True)


def room_for(size: int) -> int:
    """What a started copy of this size may need, with its logs and temporary files."""
    return int(size * 1.1) + 512 * 1024**2


# ----------------------------------------------------------------------------- the source


def rows_missing(conn: Any, left_out: Sequence[str]) -> list[str]:
    """Tables that a clone brings back without their rows, apart from those that were named."""
    found = query(conn, _ROWS_MISSING, _TABLE_TYPES, SYSTEM_DATABASES, _KEEPS_NO_ROWS)
    return [
        f"{database}.{table} ({engine})"
        for database, table, engine in found
        if not any(fnmatchcase(f"{database}.{table}", pattern) for pattern in left_out)
    ]


def _refuse_missing_rows(tables: list[str]) -> None:
    if tables:
        more = f" and {len(tables) - 3} more" if len(tables) > 3 else ""
        raise ToolError(
            f"MySQL copies only InnoDB tables, so {', '.join(tables[:3])}{more} would come back "
            "empty. Change them to InnoDB, or list them in physical.empty_tables"
        )


def lacking_rights(conn: Any, mariadb: bool) -> list[str]:
    held = rights_everywhere(_grants(conn))
    needed = [{"PROCESS"}, {"RELOAD"}] if mariadb else [{"PROCESS"}, {"BACKUP_ADMIN"}]
    if mariadb:
        needed.append({"BINLOG MONITOR", "REPLICATION CLIENT"})
        everything = "ALL PRIVILEGES" in held
    else:  # shown apart from the others, because it is a dynamic one
        everything = "ALL PRIVILEGES" in held and "BACKUP_ADMIN" in held
    return [] if everything else [min(choice) for choice in needed if not choice & held]


def _directories(conn: Any) -> list[str]:
    rows = query(conn, _ELSEWHERE_TOO)
    return [f"{name} has a DATA DIRECTORY of its own, which is not supported" for (name,) in rows]


def problems_of(conn: Any, cfg: Config) -> list[str]:
    """Why this server cannot be copied. Empty when nothing is in the way."""
    mariadb = cfg.source.engine == "mariadb"
    if lacking := lacking_rights(conn, mariadb):
        return [f"{cfg.source.user} needs for physical: {', '.join(lacking)} ON *.*"]
    found = []
    if not mariadb:
        state = query(
            conn, "select plugin_status from information_schema.plugins where plugin_name = 'clone'"
        )
        if not state or state[0][0] != "ACTIVE":
            found.append(
                "the clone plugin is not active on the server: "
                "INSTALL PLUGIN clone SONAME 'mysql_clone.so'"
            )
    if rows := query(conn, _ELSEWHERE[mariadb]):
        found.append(f"{rows[0][0]} is outside the data directory, which is not supported")
    elif mariadb:
        found += _directories(conn)
    if rows := query(conn, _ENCRYPTED[mariadb]):
        found.append(f"{rows[0][0]} is encrypted by the server, which is not supported")
    if not mariadb:
        try:
            _refuse_missing_rows(rows_missing(conn, cfg.physical.empty_tables))
        except ToolError as exc:
            found.append(str(exc))
    return found


def _size(conn: Any, mariadb: bool) -> int:
    """What InnoDB has on the disk, and everything else that this user may see."""
    others = query(conn, _OTHER_SIZE)[0][0]
    return int(query(conn, _SIZE[mariadb])[0][0] or 0) + int(others or 0)


def _settings(conn: Any) -> dict[str, str]:
    found = dict(query(conn, "show global variables where variable_name in %s", LAYOUT))
    return checked({name: found[name] for name in LAYOUT})


# ----------------------------------------------------------------------------- MySQL: clone


def _bandwidth(rate: str | None) -> int:
    """MiB per second from 50M or 50000 (kB), as pg_basebackup reads it. 0: no limit."""
    if not rate:
        return 0
    number = int(rate.rstrip("kM"))
    return number if rate.endswith("M") else max(1, number // 1024)


def _clone_statement(conn: Any, source: Endpoint, target: Path) -> str:
    tls = {"disable": "require no ssl", "require": "require ssl", "verify-ca": "require ssl"}
    return (
        f"clone instance from {conn.escape(source.user)}@{conn.escape(source.host)}"
        f":{source.port} identified by {conn.escape(source.password)}"
        f" data directory = {conn.escape(str(target))} {tls.get(source.sslmode or '', '')}"
    )


def _server_program(cfg: Config, version: str) -> Program:
    """The one that can start a copy of this server."""
    mariadb = cfg.source.engine == "mariadb"
    if not mariadb and numbers(version) < (8, 0, 17):
        raise ToolError(
            f"copies of the whole server need MySQL 8.0.17 or newer, and this one is {version}; "
            "remove `physical` from the config and use dumps"
        )
    ours = find_server(mariadb, version, cfg.physical.restore_test.bin_dir)
    if not mariadb:
        _check_clone_version(ours, version)
    return ours


def _check_clone_version(ours: Program, version: str) -> None:
    theirs = numbers(version)
    if theirs < (8, 0, 37) and ours.version != theirs:
        raise ToolError(
            f"MySQL before 8.0.37 can be copied only by the very same version: the server is "
            f"{version}, and {ours.path} is {ours.text}"
        )


_PLUGIN = "--plugin-load-add=mysql_clone.so"
_PLUGINS = (
    "select plugin_name, plugin_library from information_schema.plugins"
    " where plugin_library is not null and plugin_status = 'ACTIVE'"
)


def _load_plugins(conn: Any, wanted: list[tuple[str, str]]) -> dict[str, str]:
    """Clone insists on the plugins that the source has. Returns those that cannot be loaded."""
    missing = {}
    here = {name for name, _ in query(conn, _PLUGINS)}
    for name, library in wanted:
        if name not in here:
            try:
                query(conn, f"install plugin {quote(name)} soname {conn.escape(library)}")
            except mysql_errors() as exc:
                missing[name] = explain(exc)
    return missing


def _clone(
    cfg: Config, source: Endpoint, ours: Program, settings: dict[str, str], root: Path
) -> Path:
    """Let an empty server fetch the copy. Returns the new data directory."""
    empty, target = root / "empty", root / "data"
    extra = [
        _PLUGIN,
        "--innodb-redo-log-capacity=8M" if ours.version >= (8, 0, 30) else "",
        f"--clone-max-data-bandwidth={_bandwidth(cfg.physical.max_rate)}",
        f"--clone-ssl-ca={source.ssl_ca}" if source.ssl_ca else "",
    ]
    limit = parse_duration(cfg.physical.timeout).total_seconds()
    empty.mkdir(mode=0o700)
    LocalServer(ours, empty, root, settings, limit).initialize()
    server = LocalServer(ours, empty, root, settings, 300, [*filter(None, extra)])
    late = threading.Event()

    def stop() -> None:
        late.set()
        server.kill()

    timer = threading.Timer(limit, stop)
    timer.daemon = True
    with source.connect() as conn:
        plugins = query(conn, _PLUGINS)
    missing: dict[str, str] = {}
    try:
        with server, server.endpoint.connect() as conn:
            missing = _load_plugins(conn, plugins)
            query(conn, "set global clone_valid_donor_list = %s", f"{source.host}:{source.port}")
            timer.start()
            query(conn, _clone_statement(conn, source, target))
            timer.cancel()
    except mysql_errors() as exc:
        if late.is_set():
            raise ToolError(f"the copy was stopped after {limit:g} seconds (timeout)") from None
        why = [text for name, text in missing.items() if name in explain(exc)]
        raise ToolError(f"clone failed: {'; '.join([explain(exc), *why])}") from exc
    finally:
        timer.cancel()
    shutil.rmtree(empty)
    return target


# ----------------------------------------------------------------------------- MariaDB


def find_backup_program(bin_dir: Path | None) -> str:
    if bin_dir:
        for name in ("mariadb-backup", "mariabackup"):
            if (bin_dir / name).is_file():
                return str(bin_dir / name)
    try:
        return find_tool("mariadb-backup")
    except ToolError:
        try:
            return find_tool("mariabackup")
        except ToolError:
            raise ToolError(
                "physical backups of MariaDB need the program mariadb-backup where backup-guard "
                "runs"
            ) from None


def _backup_version(path: str) -> tuple[int, ...]:
    # "mariadb-backup based on MariaDB server 11.8.2-MariaDB debian-linux-gnu (x86_64)"
    done = subprocess.run(
        [path, "--version"], env=_program_env(), capture_output=True, text=True, timeout=60
    )
    said = done.stdout + done.stderr
    match = re.search(r"(\d+\.\d+\.\d+)-MariaDB", said)
    if not match:
        raise ToolError(f"cannot read the version of {path}: {said[:200]!r}")
    return numbers(match[1])


def server_folder(conn: Any) -> Path:
    """The data directory of the server, which has to be there under the same path."""
    folder = Path(query(conn, "select @@datadir")[0][0])
    if not os.access(folder / "ibdata1", os.R_OK) and not _has_system_files(folder):
        raise ToolError(
            f"the files of the MariaDB server cannot be read in {folder}. mariadb-backup has to "
            "run on the machine of the server, as a user who may read them (mostly mysql), or "
            "with that folder mounted under the same path; read-only is enough"
        )
    return folder


def _has_system_files(folder: Path) -> bool:
    try:
        return (folder / "mysql").is_dir() and os.access(folder / "mysql", os.R_OK | os.X_OK)
    except OSError:
        return False


def _log_numbers(conn: Any) -> tuple[int, int]:
    """How far InnoDB's own log is on the disk, and how far in memory."""
    found = {k.lower(): int(v) for k, v in query(conn, "show global status like 'Innodb_lsn%%'")}
    return found.get("innodb_lsn_flushed", 0), found.get("innodb_lsn_current", 0)


def _facts(path: Path) -> dict[str, str]:
    """'name = value' lines, as mariadb-backup writes them."""
    pairs = (line.partition("=") for line in path.read_text(errors="replace").splitlines())
    return {name.strip(): value.strip() for name, eq, value in pairs if eq}


_CHATTER = re.compile(r"^(\[\d+\] )?[\d-]+ +[\d:]+ (\d+ )?")


def _run_backup_program(source: Endpoint, args: list[str], limit: float) -> None:
    """It writes a line for every file. After an error, only the last ones say why."""
    try:
        with program(source, args, limit) as (proc, _):
            proc.wait()
    except ToolError as exc:
        if not exc.stderr:
            raise
        lines = [_CHATTER.sub("", line.strip("\a \t")) for line in exc.stderr.splitlines()]
        why = [ln for ln in lines if ln and "Warning" not in ln and " based on " not in ln]
        raise ToolError(f"mariadb-backup failed: {' | '.join(why[-3:])}", exc.stderr) from None


_FOR_PREPARE = (
    "innodb_page_size",
    "innodb_data_file_path",
    "innodb_undo_tablespaces",
    "innodb_checksum_algorithm",
)


def _mariadb_copy(
    cfg: Config, source: Endpoint, conn: Any, settings: dict[str, str], root: Path
) -> tuple[Path, Position | None]:
    opts = cfg.physical
    tool = find_backup_program(opts.restore_test.bin_dir)
    ours = _backup_version(tool)
    theirs = numbers(query(conn, "select version()")[0][0])
    if ours[:2] != theirs[:2]:
        raise ToolError(
            f"{Path(tool).name} {'.'.join(map(str, ours))} does not fit the server, which is "
            f"{'.'.join(map(str, theirs))}; both have to be of the same series"
        )
    folder = server_folder(conn)
    target = root / "data"
    limit = parse_duration(opts.timeout).total_seconds()
    began = time.monotonic()
    before = _log_numbers(conn)[0]
    args = [tool, "--backup", f"--target-dir={target}", f"--datadir={folder}", "--parallel=4"]
    _run_backup_program(source, args, limit)
    after = _log_numbers(conn)[1]
    written = _one_of(target, "mariadb_backup_checkpoints", "xtrabackup_checkpoints")
    last = int(_facts(written).get("last_lsn", 0))
    if after and not before <= last <= after:
        raise ToolError(
            f"the files in {folder} do not belong to the server at {source.describe()}: their "
            f"log is at {last}, and the server's own went from {before} to {after}"
        )
    left = max(60.0, limit - (time.monotonic() - began))
    # The program would read this file itself, but the one with the password takes its place.
    found = _facts(target / "backup-my.cnf")
    storage = [f"--{name}={found[name]}" for name in _FOR_PREPARE if found.get(name)]
    prepare = [tool, "--prepare", f"--target-dir={target}", "--use-memory=256M", *storage]
    _run_backup_program(source, prepare, left)
    if "innodb_undo_tablespaces" in found:
        settings["innodb_undo_tablespaces"] = found["innodb_undo_tablespaces"]
    try:
        info = _one_of(target, "mariadb_backup_binlog_info", "xtrabackup_binlog_info")
        file, offset, *_ = info.read_text().split()
        return target, Position.of(file, int(offset))
    except (ToolError, ValueError):
        return target, None  # the server writes no binary log


def _one_of(folder: Path, *names: str) -> Path:
    for name in names:
        if (folder / name).is_file():
            return folder / name
    raise ToolError(f"mariadb-backup wrote no {names[0]}")


# ----------------------------------------------------------------------------- taking one


def _clone_position(conn: Any) -> Position | None:
    rows = query(conn, "select binlog_file, binlog_position from performance_schema.clone_status")
    if not rows or not rows[0][0]:
        return None
    return Position.of(Path(rows[0][0]).name, int(rows[0][1]))


def _look(
    cfg: Config, ours: Program, settings: dict[str, str], data: Path, root: Path
) -> tuple[list[str], Position | None]:
    """Start the copy. Returns the databases in it and its position, if the copy knows that."""
    limit = parse_duration(cfg.physical.restore_test.start_timeout).total_seconds()
    # The plugin tells the position, and the copy has it only if it was installed for good.
    extra = [] if ours.mariadb else [_PLUGIN]
    with LocalServer(ours, data, root, settings, limit, extra) as server:
        with server.endpoint.connect() as conn:
            names = user_databases(conn)
            # Asked again here, because the copy hides nothing from us, and the source might.
            if ours.mariadb:
                if problems := _directories(conn):
                    raise ToolError(problems[0])
                return names, None
            _refuse_missing_rows(rows_missing(conn, cfg.physical.empty_tables))
            return names, _clone_position(conn)


def _mark(cfg: Config, conn: Any, position: Position | None, at: str) -> dict[str, Any]:
    """The place in the binary log that this copy goes on from, for the manifest."""
    if not cfg.binlog:
        return {}
    try:
        seen = look_at(conn, cfg.source)
        if problem := seen.problem():
            raise BinlogError(problem)
        if position is None:
            raise BinlogError("the copy does not say its position in the binary log")
        mark = Mark(seen.server, created(cfg.source, seen, position.file), position)
        ignore_case = query(conn, "select @@lower_case_table_names")[0][0] != 0
    except (BinlogError, mysql_errors()) as exc:
        why = explain(exc) if isinstance(exc, mysql_errors()) else str(exc)
        log.warning("no recovery to any moment from this backup: %s", why)
        return {}
    return {
        "binlog": {
            **mark.dump(),
            "at": at,
            "ignore_case": ignore_case,
            "all_databases": True,
            "left_out": [],
        }
    }


def _now(conn: Any) -> str:
    """The server's clock, a second on, because iso() cuts off the rest of it."""
    now = utc_now(conn)
    return iso(now + timedelta(seconds=1))


def run_server_backup(cfg: Config) -> Run:
    """Copy the whole server. Raises BackupError when it cannot even begin."""
    prepare_storage(cfg)
    check_free_space(cfg.backup.storage, cfg.backup.min_free_space_gb)
    mariadb = cfg.source.engine == "mariadb"
    source = source_endpoint(cfg.source)
    try:
        not_as_root()
        with source.connect() as conn:
            version = query(conn, "select version()")[0][0]
            if ("MariaDB" in version) != mariadb:
                raise ToolError(f"this server is {version}, which does not fit source.engine")
            ours = _server_program(cfg, version)
            if problems := problems_of(conn, cfg):
                raise ToolError("; ".join(problems))
            settings = _settings(conn)
            size = _size(conn, mariadb)
    except ToolError as exc:
        raise BackupError(str(exc)) from exc
    except mysql_errors() as exc:
        raise BackupError(f"cannot use {source.describe()}: {mask(explain(exc))}") from exc

    details = {
        "engine": cfg.source.engine,
        "source": source.describe(),
        "server_version": version,
        "client_version": ours.text,
        "server_settings": settings,
        "databases": [],
    }
    try:
        with temporary_folder(cfg, room_for(size)) as root:
            run = start_run(cfg, "physical", details)
            log.info("physical backup %s from %s", run.run_id, source.describe())
            try:
                _fill(cfg, run, source, ours, settings, root)
                finish_run(run)
            except BaseException:
                abandon_run(run)
                raise
    except ToolError as exc:
        raise BackupError(str(exc)) from exc
    return run


def _fill(
    cfg: Config,
    run: Run,
    source: Endpoint,
    ours: Program,
    settings: dict[str, str],
    root: Path,
) -> None:
    level = cfg.physical.compress
    began = time.monotonic()
    try:
        with source.connect() as conn:
            if ours.mariadb:
                data, position = _mariadb_copy(cfg, source, conn, settings, root)
            else:
                data, position = _clone(cfg, source, ours, settings, root), None
            log.info("  the server is copied, packing it")
        with source.connect() as conn:  # a new one, because that took a while
            at = _now(conn)
        out = run.workplace / ("data.tar.gz" if level else "data.tar")
        # Packed before it is started: a newer version than the server's would change the files.
        files, size = pack(data, out, level)
        run.data["cluster_files"], run.data["cluster_bytes"] = files, size
        if run.sealer and not run.sealer.readable:  # the last moment to look into it
            entry = {"name": out.name, "kind": "data", "sha256": sha256_file(out)}
            read_copy(Run(path=out.parent, data={**run.data, "files": [entry]}))
        record_file(run, out, "data", None, time.monotonic() - began)
        databases, told = _look(cfg, ours, settings, data, root)
        run.data["databases"] = databases
        run.data["consistent_at"] = at
        if cfg.physical.empty_tables and not ours.mariadb:
            run.data["empty_tables"] = cfg.physical.empty_tables
        with source.connect() as conn:
            run.data |= _mark(cfg, conn, position or told, at)
    except (ToolError, ArchiveError, OSError, mysql_errors()) as exc:
        text = explain(exc) if isinstance(exc, mysql_errors()) else mask(str(exc))
        log.error("  %s", text)
        run.data["errors"].append(text)


# ----------------------------------------------------------------------------- doctor


def findings(cfg: Config, conn: Any) -> list[tuple[bool, str]]:
    mariadb = cfg.source.engine == "mariadb"
    title = "MariaDB" if mariadb else "MySQL"
    found: list[tuple[bool, str]] = []
    try:
        not_as_root()
        version = query(conn, "select version()")[0][0]
        ours = _server_program(cfg, version)
        if mariadb:
            tool = find_backup_program(cfg.physical.restore_test.bin_dir)
            folder = server_folder(conn)
            found.append((True, f"{Path(tool).name} found, and it can read {folder}"))
        found.append((True, f"physical backups: {title} server program {ours.text} found"))
    except ToolError as exc:
        found.append((False, f"physical: {exc}"))
        if older(conn, 8, 0, 17):
            return found
    problems = problems_of(conn, cfg)
    found += [(False, f"physical: {text}") for text in problems]
    if not problems:
        size = _size(conn, mariadb)
        found.append((True, f"the server can be copied, about {human_size(size)}"))
        work = work_folder(cfg)
        if work.is_dir() and shutil.disk_usage(work).free < room_for(size):
            need = human_size(room_for(size))
            found.append((False, f"physical: a copy needs {need} in {work}, and less is free"))
    return found
