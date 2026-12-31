"""A folder that a database server and backup-guard both see.

SQL Server and SAP HANA write and read their backups themselves, as files on the server. They
cannot send them over a connection, so the files pass through a folder that both sides reach: a
folder of the same machine, a volume of two containers, or a network share. The two may know it
under different paths.
"""

from __future__ import annotations

import errno
import gzip
import logging
import os
import re
import shlex
import shutil
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import unquote, urlsplit

from .secrets import mask
from .tools import ToolError

log = logging.getLogger(__name__)

PIECE = 8 * 1024 * 1024
PREFIX = "backup_guard_"


@dataclass(frozen=True)
class SharedFolder:
    server_dir: str
    local_dir: Path

    def on_server(self, name: str) -> str:
        """The path that the server uses for a file, also when it runs on Windows."""
        windows = re.match(r"[A-Za-z]:|\\\\", self.server_dir)
        separator = "\\" if windows else "/"
        return self.server_dir.rstrip("\\/") + separator + name

    def here(self, name: str) -> Path:
        return self.local_dir / name

    def _explained(self, exc: OSError) -> ToolError:
        return ToolError(f"shared folder {self.local_dir}: {exc.strerror or exc}")

    def make(self, name: str) -> Path:
        """An empty file that the server may write to, as far as the folder allows others in.

        With the group of the server on the folder (chmod 2770), only that group gets access.
        """
        path = self.here(name)
        try:
            path.unlink(missing_ok=True)
            os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
            self.open_up(path)
        except OSError as exc:
            raise self._explained(exc) from exc
        return path

    def open_up(self, path: Path) -> None:
        """Give a file to the users who may enter the folder, and to nobody else."""
        folder = self.local_dir.stat()
        mode = folder.st_mode & 0o666
        try:
            if path.stat().st_gid != folder.st_gid:
                os.chown(path, -1, folder.st_gid)
        except PermissionError:  # a group that this user is not in
            pass
        try:
            path.chmod(mode)
        except PermissionError:  # some network shares have their own idea of rights
            log.debug("cannot change the mode of %s", path)

    def remove(self, *names: str) -> None:
        for name in names:
            try:
                self.here(name).unlink(missing_ok=True)
            except OSError as exc:
                log.warning("  delete %s yourself: %s", self.here(name), exc.strerror)

    def names(self, prefix: str) -> list[str]:
        try:
            return sorted(p.name for p in self.local_dir.iterdir() if p.name.startswith(prefix))
        except OSError as exc:
            raise self._explained(exc) from exc

    def take(self, name: str, out: Path, level: int = 0) -> None:
        """Move a file into the backup, packed when its new name ends with .gz."""
        path = self.here(name)
        try:
            if out.suffix == ".gz":
                with path.open("rb") as source, out.open("xb") as raw:
                    with gzip.GzipFile(out.stem, "wb", level, raw) as packed:
                        shutil.copyfileobj(source, packed, PIECE)
                return
            if path.stat().st_uid == os.geteuid():
                try:
                    path.rename(out)
                    return
                except OSError as exc:
                    if exc.errno != errno.EXDEV:
                        raise
            with path.open("rb") as source, out.open("xb") as target:
                shutil.copyfileobj(source, target, PIECE)
        except OSError as exc:
            raise self._explained(exc) from exc

    def problem(self) -> str | None:
        """What stops backup-guard itself from using the folder."""
        if not self.local_dir.is_dir():
            return f"the shared folder {self.local_dir} is not there"
        if not os.access(self.local_dir, os.R_OK | os.W_OK | os.X_OK):
            return f"the shared folder {self.local_dir} is not writable for this user"
        return None

    def is_open_to_all(self) -> bool:
        return bool(self.local_dir.stat().st_mode & 0o007)


def shared_folder(server_dir: str | None, local_dir: str | Path | None) -> SharedFolder:
    if not server_dir:
        raise ToolError("server_dir is missing: the folder for backup files, as the server sees it")
    return SharedFolder(server_dir, Path(local_dir or server_dir))


def parse_pairs(value: str, keys: set[str]) -> dict[str, str]:
    """'key=value key=value', with quotes where a value holds spaces."""
    lexer = shlex.shlex(value, posix=True)
    lexer.whitespace_split = True
    lexer.commenters = ""
    lexer.escape = ""  # C:\Backups stays what it is
    try:
        pairs = [part.partition("=") for part in lexer]
    except ValueError as exc:
        raise ToolError(f"not a valid connection string: {exc}") from None
    if bad := [key for key, eq, _ in pairs if not eq or key not in keys]:
        listed = " ".join(f"{key}=..." for key in sorted(keys))
        raise ToolError(f"not a valid connection string: {mask(bad[0])!r}; use {listed}")
    return {key: found for key, _, found in pairs}


def parse_target(value: str, schemes: tuple[str, ...], keys: set[str]) -> dict[str, str]:
    """The parts of a connection string: key=value pairs, or an address with ?key=value."""
    if not value.startswith(schemes):
        return parse_pairs(value, keys)
    try:
        url = urlsplit(value)
        found = {"host": url.hostname, "port": url.port, "user": url.username}
    except ValueError as exc:
        raise ToolError(f"not a valid connection string: {exc}") from None
    found |= {"password": url.password}
    parts = {k: unquote(str(v)) for k, v in found.items() if v is not None}
    for key, _, setting in (part.partition("=") for part in url.query.split("&") if part):
        if key not in keys - set(found):
            raise ToolError(f"not a valid connection string: {mask(key)!r}")
        parts[key] = unquote(setting)
    return parts
