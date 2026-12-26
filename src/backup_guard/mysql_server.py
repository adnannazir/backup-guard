"""A MySQL or MariaDB server of our own, on a copy of the data and out of everyone's reach.

It listens on a socket in a private folder only, reads no configuration file, runs no events,
starts no replication and writes no binary log. So the copy of a production server cannot act on
the outside world, whatever is in it.

To get in, an account with a random password is created when the server starts. The server's own
accounts and rights stay as they are, and this one is gone again before the copy is handed over.
"""

from __future__ import annotations

import logging
import os
import re
import secrets as random_secrets
import shutil
import signal
import subprocess
import tempfile
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .mysqltools import Endpoint, _program_env, query
from .secrets import mask, register
from .tools import ToolError

log = logging.getLogger(__name__)

ACCOUNT = "backup-guard-copy"
_FOLDERS = ("/usr/sbin", "/usr/local/sbin", "/usr/libexec", "/usr/local/mysql/bin", "/usr/bin")
_PID_FILE = "server.pid"
_STOPPING = 600.0
_STAMP = re.compile(r"^[\d-]{10}[T ][\d:.]+Z? +\d+ ")

# What the files of a server depend on. These have to be the same when they are used again.
LAYOUT = ("innodb_page_size", "innodb_data_file_path", "lower_case_table_names")

_BOTH = """
--skip-networking --skip-log-bin --skip-slave-start --event-scheduler=OFF --local-infile=0
--innodb-buffer-pool-size=256M --innodb-flush-log-at-trx-commit=0 --innodb-doublewrite=0
--max-allowed-packet=1G --max-connections=20
""".split()
_MYSQL = """
--mysqlx=OFF --persisted-globals-load=OFF --secure-file-priv=NULL
--loose-group-replication-start-on-boot=OFF
--loose-auto-generate-certs=OFF --loose-sha256-password-auto-generate-rsa-keys=OFF
--loose-caching-sha2-password-auto-generate-rsa-keys=OFF
""".split()


def not_as_root() -> None:
    if os.geteuid() == 0:
        raise ToolError(
            "a database server does not start as root; run backup-guard as an ordinary user"
        )


@dataclass(frozen=True)
class Program:
    """mysqld or mariadbd."""

    path: Path
    mariadb: bool
    version: tuple[int, ...]  # all three numbers

    @property
    def text(self) -> str:
        return ".".join(map(str, self.version))


def _names(mariadb: bool) -> tuple[str, ...]:
    return ("mariadbd", "mysqld") if mariadb else ("mysqld",)


def _candidates(mariadb: bool, configured: Path | None) -> Iterable[Path]:
    folders = [configured] if configured else [*os.environ.get("PATH", "").split(os.pathsep)]
    folders += [] if configured else _FOLDERS
    seen = set()
    for folder in filter(None, folders):
        for name in _names(mariadb):
            path = Path(folder) / name
            if path not in seen and path.is_file() and os.access(path, os.X_OK):
                seen.add(path)
                yield path


def numbers(version: str) -> tuple[int, ...]:
    """The numbers of '8.4.7-7' or '11.8.2-MariaDB-log'."""
    match = re.match(r"(\d+)\.(\d+)(?:\.(\d+))?", version)
    if not match:
        raise ToolError(f"cannot read the server version {version!r}")
    return tuple(int(part or 0) for part in match.groups())


def _look_at(path: Path) -> Program | None:
    try:
        done = subprocess.run(
            [str(path), "--no-defaults", "--version"],
            env=_program_env(),
            capture_output=True,
            text=True,
            timeout=60,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        log.debug("%s: %s", path, exc)
        return None
    match = re.search(r"Ver (\d+\.\d+\.\d+)", done.stdout)
    return Program(path, "MariaDB" in done.stdout, numbers(match[1])) if match else None


def find_server(mariadb: bool, version: str, configured: Path | None = None) -> Program:
    """The server program that can open the files of a server of this version."""
    title = "MariaDB" if mariadb else "MySQL"
    wanted = numbers(version)
    series = f"{wanted[0]}.{wanted[1]}"
    others = []
    for path in _candidates(mariadb, configured):
        found = _look_at(path)
        if found is None or found.mariadb != mariadb:
            continue
        # MySQL refuses files that a newer server has written, even within a series.
        if found.version[:2] == wanted[:2] and (mariadb or found.version >= wanted):
            return found
        others.append(f"{found.path} is {found.text}")
    where = str(configured) if configured else "the usual folders or on PATH"
    needed = f"{title} {series}" if mariadb else f"{title} {series}, {version} or newer,"
    raise ToolError(
        f"physical backups need the server program of {needed} where backup-guard runs; not found "
        f"in {where}" + (f" ({'; '.join(others)})" if others else "")
    )


def layout_options(settings: dict[str, Any]) -> list[str]:
    return [f"--{name.replace('_', '-')}={value}" for name, value in settings.items()]


class LocalServer:
    """Runs from __enter__ to __exit__. `root` takes its log and its temporary files."""

    def __init__(
        self,
        program: Program,
        data: Path,
        root: Path,
        settings: dict[str, Any],
        timeout: float,
        extra: Sequence[str] = (),
    ) -> None:
        self.program, self.data, self.root = program, data, root
        self.options = [*layout_options(settings), *extra]
        self.timeout = timeout
        self.log_file = root / "server.err"  # MariaDB would add this suffix to any other
        self.started_in = 0.0
        self._password = random_secrets.token_urlsafe(24) + "aA1!"
        self._process: subprocess.Popen | None = None
        self._folder: Path | None = None

    @property
    def endpoint(self) -> Endpoint:
        return Endpoint(
            host=str(self._folder / "s"),
            user=ACCOUNT,
            password=self._password,
            sslmode="disable",
            mariadb=self.program.mariadb,
        )

    def _command(self, *more: str) -> list[str]:
        return [
            str(self.program.path),
            "--no-defaults",  # has to be the first one
            f"--datadir={self.data}",
            f"--log-error={self.log_file}",
            f"--pid-file={self.root / _PID_FILE}",
            f"--tmpdir={self.root}",
            *_BOTH,
            *([] if self.program.mariadb else _MYSQL),
            *self.options,
            *more,
        ]

    def initialize(self) -> None:
        """Make a new, empty server in `data`. MySQL only."""
        try:
            done = subprocess.run(
                self._command("--initialize-insecure"),
                env=_program_env(),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=600,
            )
        except subprocess.TimeoutExpired:
            raise ToolError("preparing a new server took longer than 10 minutes") from None
        if done.returncode:
            raise ToolError(f"cannot prepare a new server: {self.last_words()}")

    def __enter__(self) -> LocalServer:
        register(self._password)
        # A short path: socket names are limited to about 100 characters.
        self._folder = Path(tempfile.mkdtemp(prefix="bgs-"))
        welcome = self._folder / "init.sql"
        by = "" if self.program.mariadb else " with caching_sha2_password"
        account = f"'{ACCOUNT}'@'localhost'"
        welcome.touch(mode=0o600)
        welcome.write_text(
            f"drop user if exists {account};\n"
            f"create user {account} identified{by} by '{self._password}';\n"
            f"grant all on *.* to {account} with grant option;\n"
        )
        began = time.monotonic()
        try:
            with self.log_file.open("ab") as out:
                self._process = subprocess.Popen(
                    self._command(f"--socket={self.endpoint.host}", f"--init-file={welcome}"),
                    env=_program_env(),
                    stdin=subprocess.DEVNULL,
                    stdout=out,
                    stderr=out,
                    # Ctrl-C ends backup-guard, which then stops the server in an orderly way.
                    start_new_session=True,
                )
            self._wait(began + self.timeout)
            welcome.unlink()
        except BaseException:
            self.kill()
            raise
        self.started_in = time.monotonic() - began
        return self

    def _wait(self, deadline: float) -> None:
        while True:
            try:
                with self.endpoint.connect():
                    return
            except ToolError:
                raise
            except Exception as exc:  # it is not that far yet
                if self._process.poll() is not None:
                    raise ToolError(f"the copy did not start: {self.last_words()}") from None
                if time.monotonic() > deadline:
                    raise ToolError(
                        f"the copy did not open within {self.timeout:g} seconds "
                        f"(restore_test.start_timeout): {mask(str(exc))}"
                    ) from None
            time.sleep(0.2)

    def __exit__(self, kind: type | None, *_exc: object) -> None:
        if kind is None:
            self.stop()
        else:
            self.kill()

    def forget_account(self) -> None:
        """Before the copy is handed over. Nobody can connect any more."""
        with self.endpoint.connect() as conn:
            query(conn, f"drop user '{ACCOUNT}'@'localhost'")

    @property
    def running(self) -> bool:
        return self._process is not None and self._process.poll() is None

    def stop(self) -> None:
        """An orderly end, after which the files are complete. Raises ToolError."""
        try:
            if not self.running:
                raise ToolError(f"the copy has crashed: {self.last_words()}")
            self._process.send_signal(signal.SIGTERM)
            try:
                code = self._process.wait(_STOPPING)
            except subprocess.TimeoutExpired:
                raise ToolError("the server of the copy does not stop") from None
            if code:
                raise ToolError(f"the copy did not stop in good order: {self.last_words()}")
        finally:
            self.kill()

    def kill(self) -> None:
        if self.running:
            self._process.kill()
        if self._process is not None:
            self._process.wait()
        if self._folder is not None:
            shutil.rmtree(self._folder, ignore_errors=True)

    def last_words(self) -> str:
        try:
            lines = self.log_file.read_text(errors="replace").splitlines()
        except OSError:
            return "it wrote no log"
        serious = [ln for ln in lines if "[ERROR]" in ln or "signal" in ln or "Assertion" in ln]
        # The first errors say what was wrong, and the others follow from them.
        said = [_STAMP.sub("", line)[:250] for line in (serious[:3] or lines[-3:])]
        return mask(" | ".join(said))


def stop_leftover(root: Path) -> None:
    """End a server that a killed backup-guard has left behind in this folder."""
    try:
        pid = int((root / _PID_FILE).read_text())
        command = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
    except (OSError, ValueError):
        return
    if f"--pid-file={root / _PID_FILE}".encode() not in command:
        return  # the number belongs to another program by now
    log.warning("stopping the server that an interrupted run has left in %s", root)
    try:
        os.kill(pid, signal.SIGKILL)
        for _ in range(100):
            os.kill(pid, 0)
            time.sleep(0.1)
    except OSError:
        pass
