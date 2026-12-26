"""Physical backups: a pg_basebackup copy of the whole cluster, checked file by file.

A run holds what `pg_basebackup --format=tar --wal-method=stream` writes:

    base.tar.gz        the data directory
    16385.tar.gz       one archive per extra tablespace, named after its OID
    pg_wal.tar.gz      the WAL needed to make the copy consistent
    backup_manifest    PostgreSQL's own list of every file with its SHA-256

An incremental backup looks the same, but holds only what has changed since the backup before it:
see incremental.py.

The WAL in the run is enough to start the copy as it was when the backup ended. To go on from
there to a later moment, PostgreSQL needs the WAL archive as well: see wal.py.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import tarfile
import time
import zlib
from collections.abc import Callable, Iterator
from pathlib import Path, PurePosixPath
from typing import IO, TYPE_CHECKING, Any

from .backup import (
    BackupError,
    abandon_run,
    check_free_space,
    finish_run,
    prepare_storage,
    record_file,
    start_run,
)
from .config import Config
from .crypto import open_file, open_gzip
from .durations import parse_duration
from .manifest import Run, iso, utcnow
from .pgtools import (
    Endpoint,
    identify_system,
    list_databases,
    server_info,
    source_endpoint,
    tool_major_version,
)
from .secrets import mask
from .tools import ToolError, run_tool
from .wal import read_wal_range

if TYPE_CHECKING:
    from .incremental import Basis

log = logging.getLogger(__name__)

MANIFEST_FILE = "backup_manifest"
_CHUNK = 1024 * 1024


class ArchiveError(Exception):
    """An archive of a physical backup is damaged or holds something unexpected."""


# ----------------------------------------------------------------------------- taking one


def _system_identifier(source: Endpoint) -> str | None:
    try:
        return identify_system(source)[0]
    except Exception as exc:  # pg_basebackup will say the same, in more detail
        log.debug("cannot identify the cluster: %s", mask(str(exc)))
        return None


def _server_clock(source: Endpoint) -> str | None:
    try:
        with source.connect() as conn:
            # Rounded up, because iso() cuts the rest of the second off.
            return iso(conn.execute("select clock_timestamp() + interval '1 s'").fetchone()[0])
    except Exception:  # the copy is good all the same
        return None


def run_physical_backup(cfg: Config) -> Run:
    if cfg.source.engine != "postgresql":
        from .mysql_physical import run_server_backup

        return run_server_backup(cfg)
    opts = cfg.physical
    prepare_storage(cfg)
    check_free_space(cfg.backup.storage, cfg.backup.min_free_space_gb)
    source = source_endpoint(cfg.source)
    try:
        major, version = server_info(source)
        system_id = _system_identifier(source)
        databases = list_databases(source, [])
        settings = _settings(source)
    except Exception as exc:
        raise BackupError(f"cannot connect to {source.describe()}: {mask(str(exc))}") from exc
    if major < 13:
        raise BackupError(f"physical backups need PostgreSQL 13 or newer; the server is {major}")
    client = tool_major_version("pg_basebackup")
    if client < major:
        raise BackupError(f"pg_basebackup {client} cannot copy a PostgreSQL {major} server")

    facts = {
        "source": source.describe(),
        "server_version": version,
        "server_major": major,
        "system_identifier": system_id,
        "data_checksums": settings.get("data_checksums"),
        "client_version": client,
        "databases": databases,
    }
    from .incremental import choose_basis, summaries_problem  # it needs this module itself

    problem = summaries_problem(major, settings.get("summarize_wal"))
    basis = choose_basis(cfg, facts, problem, utcnow())
    run = start_run(cfg, "physical", facts)
    log.info("physical backup %s from %s", run.run_id, source.describe())
    data = run.workplace / "data"
    t0 = time.monotonic()
    args = [
        "pg_basebackup",
        "--no-password",
        "-d",
        source.conninfo,
        "-D",
        str(data),
        "--format=tar",
        "--wal-method=stream",
        f"--checkpoint={opts.checkpoint}",
        "--manifest-checksums=SHA256",
        f"--label=backup-guard {run.run_id}",
    ]
    if opts.compress:  # version 15 refuses level 0; no option at all means no compression
        args += ["-Z", str(opts.compress)]
    if opts.max_rate:
        args.append(f"--max-rate={opts.max_rate}")
    try:
        try:
            _copy(run, source, args, parse_duration(opts.timeout).total_seconds(), basis)
            run.data["consistent_at"] = _server_clock(source)
            if run.sealer and not run.sealer.readable:
                _look_now(run, data)
            for path in sorted(data.iterdir()):
                record_file(run, path, _kind(path.name), None, time.monotonic() - t0)
            data.rmdir()
            manifest = read_backup_manifest(run.path / MANIFEST_FILE)
            run.data["cluster_files"] = len(manifest)
            run.data["cluster_bytes"] = sum(size for size, _ in manifest.values())
            run.data["wal"] = read_wal_range(run.path / MANIFEST_FILE, system_id)
        except (ToolError, ArchiveError) as exc:
            log.error("  %s", exc)
            run.data["errors"].append(str(exc))
        finish_run(run)
    except BaseException:
        abandon_run(run)
        raise
    return run


def _look_now(run: Run, data: Path) -> None:
    """Check every file of the copy before it is encrypted for someone who is not here."""
    files = [{"name": path.name, "kind": _kind(path.name)} for path in data.iterdir()]
    check_cluster(Run(path=data, data={**run.data, "files": files}))


def _settings(source: Endpoint) -> dict[str, str]:
    """Those that decide about incremental backups. summarize_wal is there from version 17 on."""
    with source.connect() as conn:
        rows = conn.execute(
            "select name, setting from pg_settings"
            " where name in ('data_checksums', 'summarize_wal', 'wal_summary_keep_time')"
        ).fetchall()
    return dict(rows)


def _copy(run: Run, source: Endpoint, args: list[str], limit: float, basis: Basis) -> None:
    """Copy only the changes, if there is something to build on and the server agrees."""
    from .incremental import was_refused

    why = basis.why_full
    if basis.parent:
        log.info("  only what has changed since %s", basis.parent.run_id)
        try:
            run_tool([*args, f"--incremental={basis.manifest}"], source, timeout=limit)
            run.data["incremental_of"] = basis.parent.run_id
            return
        except ToolError as exc:
            why = was_refused(exc)
            if why is None:
                raise
    if why:
        log.info("  a full one: %s", why)
        run.data["full_because"] = why
    run_tool(args, source, timeout=limit)


def _kind(name: str) -> str:
    if name == MANIFEST_FILE:
        return "backup_manifest"
    stem = name.split(".", 1)[0]
    return {"base": "base", "pg_wal": "wal"}.get(stem, "tablespace")


# ----------------------------------------------------------------------------- reading one


def read_backup_manifest(path: Path) -> dict[str, tuple[int, str]]:
    """{file path: (size, sha256)} after checking the manifest's checksum of itself."""
    try:
        raw = path.read_bytes()
        data = json.loads(raw)
        marker = raw.rindex(b'"Manifest-Checksum"')
        if hashlib.sha256(raw[:marker]).hexdigest() != data["Manifest-Checksum"]:
            raise ArchiveError(f"{MANIFEST_FILE}: its own checksum does not match")
        files = {}
        for entry in data["Files"]:
            name = entry.get("Path")
            if name is None:  # not valid UTF-8, so PostgreSQL wrote it in hex
                name = os.fsdecode(bytes.fromhex(entry["Encoded-Path"]))
            if entry.get("Checksum-Algorithm") != "SHA256":
                raise ArchiveError(f"{MANIFEST_FILE}: {name} has no SHA-256 checksum")
            files[name] = (int(entry["Size"]), entry["Checksum"])
        return files
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        raise ArchiveError(f"{MANIFEST_FILE} cannot be read: {exc}") from exc


def archives(run: Run) -> Iterator[tuple[dict[str, Any], str]]:
    """Each archive of the run with the folder its contents belong in ("" = data directory)."""
    for entry in run.files:
        kind = entry.get("kind")
        if kind == "base":
            yield entry, ""
        elif kind == "wal":
            yield entry, "pg_wal/"
        elif kind == "tablespace":
            yield entry, f"pg_tblspc/{tablespace_oid(entry)}/"


def tablespace_oid(entry: dict[str, Any]) -> str:
    oid = entry["name"].split(".", 1)[0]
    if not oid.isdigit():
        raise ArchiveError(f"{entry['name']}: not a tablespace archive")
    return oid


def _safe_member(name: str) -> str:
    path = PurePosixPath(name)
    if path.is_absolute() or ".." in path.parts or "\0" in name:
        raise ArchiveError(f"unsafe path in the archive: {name!r}")
    return str(path)


def _open_plain(path: Path) -> IO[bytes]:
    """pg_basebackup flushes in the middle of its gzip data, which tarfile's own streaming
    gzip reader takes for the end of the file. The gzip module reads it correctly."""
    fh = open_file(path)
    if fh.peek(2)[:2] != b"\x1f\x8b":
        return fh
    fh.close()
    return open_gzip(path)


def walk_archive(
    path: Path, prefix: str, on_file: Callable[[str, IO[bytes], int], None], on_dir=None
) -> None:
    """Call back for every file in a tar or tar.gz. Links are never followed or created."""
    try:
        with _open_plain(path) as raw, tarfile.open(fileobj=raw, mode="r|") as tar:
            for member in tar:
                name = _safe_member(member.name)
                if member.isreg():
                    on_file(prefix + name, tar.extractfile(member), member.size)
                elif member.isdir():
                    if on_dir and name != ".":
                        on_dir(prefix + name)
                elif not (member.issym() and name.startswith(("pg_tblspc/", "pg_wal"))):
                    raise ArchiveError(f"{path.name}: unexpected entry {member.name!r}")
    except (tarfile.TarError, EOFError, zlib.error, OSError) as exc:
        raise ArchiveError(f"{path.name}: damaged archive: {exc}") from exc


def check_cluster(run: Run, sink: Callable[[str, bytes], None] | None = None, on_dir=None) -> int:
    """Read every archive and compare each file with PostgreSQL's backup_manifest.

    With a sink, the contents are also handed over for writing. Returns the number of
    files compared. Raises ArchiveError on the first few problems.
    """
    expected = read_backup_manifest(run.path / MANIFEST_FILE)
    seen: set[str] = set()
    problems: list[str] = []
    wal_segments = 0

    def on_file(name: str, stream: IO[bytes], size: int) -> None:
        nonlocal wal_segments
        digest = hashlib.sha256()
        got = 0
        if sink:
            sink(name, b"")
        while block := stream.read(_CHUNK):
            digest.update(block)
            got += len(block)
            if sink:
                sink(name, block)
        if name.startswith("pg_wal/"):
            wal_segments += len(PurePosixPath(name).name) == 24
            return  # PostgreSQL does not list WAL in the manifest; pg_verifybackup parses it
        if name in seen:
            problems.append(f"{name}: is there twice")
        seen.add(name)
        if name not in expected:
            problems.append(f"{name}: not in {MANIFEST_FILE}")
        elif (got, digest.hexdigest()) != expected[name]:
            problems.append(f"{name}: does not match {MANIFEST_FILE}")

    for entry, prefix in archives(run):
        walk_archive(run.path / entry["name"], prefix, on_file, on_dir)
    problems += [f"{name}: missing" for name in sorted(set(expected) - seen)]
    if not wal_segments:
        problems.append("no WAL in the backup; it cannot be started")
    if problems:
        more = f"; and {len(problems) - 5} more" if len(problems) > 5 else ""
        raise ArchiveError("; ".join(problems[:5]) + more)
    return len(seen)


def unpack_cluster(run: Run, data_dir: Path, tablespaces: dict[str, Path], wal: bool = True) -> int:
    """Write the files of this run to data_dir, checking each one on the way.

    Without `wal`, the WAL is only checked. For an incremental run, this gives a piece that
    PostgreSQL cannot start: see incremental.unpack_any.

    Every tablespace needs a new, empty folder: {oid: folder}. The original locations are
    never used, because on the source machine they belong to the running server.
    """
    oids = {tablespace_oid(e) for e in run.files if e.get("kind") == "tablespace"}
    if oids != set(tablespaces):
        raise ArchiveError(f"folders are needed for these tablespaces: {sorted(oids) or 'none'}")
    for folder in (data_dir, *tablespaces.values()):
        folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        if any(folder.iterdir()):
            raise ArchiveError(f"{folder} is not empty")
        folder.chmod(0o700)

    def place(name: str) -> Path:
        parts = name.split("/", 2)
        if parts[0] == "pg_tblspc" and len(parts) > 2:
            if parts[1] not in tablespaces:
                raise ArchiveError(f"{name}: belongs to no tablespace archive")
            return tablespaces[parts[1]] / parts[2]
        return data_dir / name

    current: tuple[str, IO[bytes]] | None = None

    def sink(name: str, block: bytes) -> None:
        nonlocal current
        if not wal and name.startswith("pg_wal/"):
            return
        if current is None or current[0] != name:
            if current:
                current[1].close()
            path = place(name)
            path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            current = (name, open(path, "xb", opener=_private))  # noqa: SIM115
        current[1].write(block)

    try:
        files = check_cluster(
            run, sink, lambda name: place(name).mkdir(mode=0o700, parents=True, exist_ok=True)
        )
    except FileExistsError as exc:
        raise ArchiveError(f"the archives hold a file twice: {exc.filename}") from exc
    finally:
        if current:
            current[1].close()
    links = data_dir / "pg_tblspc"
    links.mkdir(mode=0o700, exist_ok=True)
    for oid, folder in tablespaces.items():
        (links / oid).symlink_to(folder.resolve())
    (data_dir / MANIFEST_FILE).write_bytes((run.path / MANIFEST_FILE).read_bytes())
    return files


def _private(path: str, flags: int) -> int:
    return os.open(path, flags, 0o600)


def point_tablespaces(data_dir: Path, tablespaces: dict[str, Path]) -> None:
    """Rewrite tablespace_map. When it starts, PostgreSQL recreates the links from this file,
    and the original file names the folders of the server that was backed up."""
    path = data_dir / "tablespace_map"
    if tablespaces:
        lines = []
        for oid, folder in sorted(tablespaces.items()):
            escaped = str(folder.resolve()).replace("\\", "\\\\").replace("\n", "\\\n")
            lines.append(f"{oid} {escaped}\n")
        path.write_text("".join(lines))
    else:
        path.unlink(missing_ok=True)


def physical_problem(run: Run) -> str | None:
    """For verify: None when every file of the cluster matches."""
    if run.data.get("engine") in ("mysql", "mariadb"):
        from .mysql_physical import copy_problem

        return copy_problem(run)
    if not {"base", "wal", "backup_manifest"} <= {e.get("kind") for e in run.files}:
        return "the run lacks base, WAL or backup_manifest"
    try:
        check_cluster(run)
    except ArchiveError as exc:
        return str(exc)
    return None
