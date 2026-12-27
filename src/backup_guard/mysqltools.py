"""Connections to MySQL and MariaDB, for their client programs and for PyMySQL.

The programs read host, user and password from a nameless temporary file that only this process
and its children can open. So the password is neither in `ps`, nor in the environment, nor left
behind on the disk, and settings in someone's ~/.my.cnf cannot change what is backed up.
"""

from __future__ import annotations

import logging
import re
import shlex
import subprocess
import tempfile
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import IO, Any
from urllib.parse import unquote, urlsplit

from .config import SourceConfig
from .secrets import child_env, mask, register
from .tools import ToolError, find_tool, password_from

log = logging.getLogger(__name__)

SYSTEM_DATABASES = ("information_schema", "performance_schema", "mysql", "sys", "ndbinfo")

# They can say how a connection is secured, and older ones cannot. Servers may be older than that.
OLDEST_PROGRAMS = (5, 7)

_KEYS = {"host", "port", "user", "password", "sslmode", "ssl_ca"}
_SSL_MODES = {
    "disable": "DISABLED",
    "allow": "PREFERRED",
    "prefer": "PREFERRED",
    "require": "REQUIRED",
    "verify-ca": "VERIFY_CA",
    "verify-full": "VERIFY_IDENTITY",
}


def quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _program_env() -> dict[str, str]:
    return {k: v for k, v in child_env().items() if k != "MYSQL_PWD"}


def _option(name: str, value: object) -> str:
    text = str(value)
    if "\n" in text or "\r" in text:
        raise ToolError(f"{name} must not contain a line break")
    return '{}="{}"'.format(name, text.replace("\\", "\\\\").replace('"', '\\"'))


@dataclass(frozen=True)
class Endpoint:
    """Where to connect to. A `host` that starts with / is a socket file."""

    host: str = "localhost"
    port: int = 3306
    user: str = "root"
    password: str = ""
    sslmode: str | None = None
    ssl_ca: str | None = None
    mariadb: bool = False

    def describe(self) -> str:
        return f"{self.user}@{self.host}:{self.port}/"

    def env(self) -> dict[str, str]:
        return _program_env()

    def options(self) -> str:
        """The [client] section of an option file."""
        lines = ["[client]", _option("user", self.user), _option("password", self.password)]
        if self.host.startswith("/"):
            lines += [_option("socket", self.host), "protocol=socket"]
        else:
            # Without this, the programs take "localhost" for a socket and ignore the port.
            lines += [_option("host", self.host), f"port={self.port}", "protocol=tcp"]
        if self.ssl_ca:
            lines.append(_option("ssl-ca", self.ssl_ca))
        verify = self.sslmode in ("verify-ca", "verify-full")
        if not self.mariadb:
            lines.append(f"ssl-mode={_SSL_MODES[self.sslmode or 'prefer']}")
            if not verify:  # lets the password be sent encrypted on a connection without TLS
                # "loose", because the programs of MySQL before 5.7.23 do not know it.
                lines.append("loose-get-server-public-key")
        elif self.sslmode == "disable":
            lines.append("skip-ssl")
        else:
            lines += ["ssl"] if verify or self.sslmode == "require" else []
            lines.append("ssl-verify-server-cert" if verify else "skip-ssl-verify-server-cert")
        return "\n".join(lines) + "\n"

    @contextmanager
    def option_file(self) -> Iterator[int]:
        """A file descriptor for the options, open for child processes."""
        with tempfile.TemporaryFile() as fh:
            fh.write(self.options().encode())
            fh.seek(0)
            yield fh.fileno()

    @contextmanager
    def connect(self, database: str | None = None) -> Iterator[Any]:
        """A PyMySQL connection in autocommit mode."""
        pymysql = _driver()
        ssl: dict[str, Any] = {}
        if self.sslmode == "disable":
            ssl["ssl_disabled"] = True
        elif self.sslmode in ("verify-ca", "verify-full"):
            ssl = {
                "ssl_ca": self.ssl_ca,
                "ssl_verify_cert": True,
                "ssl_verify_identity": self.sslmode == "verify-full",
            }
        elif self.sslmode == "require":
            ssl["ssl"] = {"check_hostname": False, "verify_mode": False}
        where = (
            {"unix_socket": self.host}
            if self.host.startswith("/")
            else {"host": self.host, "port": self.port}
        )
        try:
            conn = pymysql.connect(
                **where,
                **ssl,
                user=self.user,
                password=self.password,
                database=database,
                charset="utf8mb4",
                autocommit=True,
                connect_timeout=15,
                program_name="backup-guard",
            )
        except pymysql.err.OperationalError as exc:
            if not re.search(r"(?i)wrong.version|unsupported.protocol", str(exc)):
                raise
            raise ToolError(
                f"{self.host}:{self.port} speaks only an old kind of TLS that is no longer safe. "
                "Set sslmode to disable, and use a network that you trust"
            ) from exc
        try:
            # Long statements must not be cut short by a limit that is meant for applications.
            version = server_version(conn)
            if version is None or version >= (5, 7, 8):  # there was no limit before
                query(conn, no_limit(mariadb=version is None))
            yield conn
        finally:
            try:
                conn.close()
            except Exception as exc:  # the connection was lost: that cannot spoil a good result
                log.debug("closing the connection: %s", exc)


def no_limit(mariadb: bool) -> str:
    return f"set session {'max_statement_time' if mariadb else 'max_execution_time'} = 0"


def server_version(conn: Any) -> tuple[int, ...] | None:
    """All three numbers of a MySQL server. None for MariaDB, which has other numbers."""
    text = conn.get_server_info()
    if "MariaDB" in text:
        return None
    match = re.match(r"(\d+)\.(\d+)\.(\d+)", text)
    if not match:
        raise ToolError(f"cannot read the server version {text!r}")
    return tuple(int(part) for part in match.groups())


def older(conn: Any, *version: int) -> bool:
    """Whether this is a MySQL server from before that version."""
    found = server_version(conn)
    return found is not None and found < version


def utc_now(conn: Any) -> datetime:
    """The clock of the server."""
    digits = "" if older(conn, 5, 6, 4) else "6"  # whole seconds only
    now = query(conn, f"select utc_timestamp({digits})")[0][0]
    return now.replace(tzinfo=timezone.utc)


def _driver() -> Any:
    try:
        import pymysql
    except ImportError:
        raise ToolError(
            "MySQL and MariaDB need the PyMySQL package: pip install 'backup-guard[mysql]'"
        ) from None
    return pymysql


def query(conn: Any, sql: str, *args: object) -> list[tuple]:
    with conn.cursor() as cursor:
        cursor.execute(sql, args or None)
        return list(cursor.fetchall())


def source_endpoint(source: SourceConfig) -> Endpoint:
    password = password_from(source.password_env or "MYSQL_PWD", required=bool(source.password_env))
    return Endpoint(
        host=source.host,
        port=source.port,
        user=source.user,
        password=password or "",
        sslmode=source.sslmode,
        ssl_ca=str(source.ssl_ca) if source.ssl_ca else None,
        mariadb=source.engine == "mariadb",
    )


def _parse_target(text: str) -> dict[str, str]:
    if re.match(r"(mysql|mariadb)://", text):
        url = urlsplit(text)
        if url.query or url.path.strip("/"):
            raise ToolError("a mysql:// address may only hold user, password, host and port")
        found = {"host": url.hostname, "port": url.port, "user": url.username}
        found["password"] = url.password
        return {k: unquote(str(v)) for k, v in found.items() if v is not None}
    try:
        pairs = [part.partition("=") for part in shlex.split(text)]
    except ValueError as exc:
        raise ToolError(f"not a valid connection string: {exc}") from None
    if bad := [key for key, eq, _ in pairs if not eq or key not in _KEYS]:
        raise ToolError(
            f"not a valid connection string: {mask(bad[0])!r}; use host=... port=... user=... "
            "password=... sslmode=... ssl_ca=..."
        )
    return {key: value for key, _, value in pairs}


def target_endpoint(text: str, password_env: str | None = None, mariadb: bool = False) -> Endpoint:
    """Endpoint from 'host=... user=...' or mysql://user@host:port."""
    parts = _parse_target(text)
    password = parts.get("password")
    if password_env:
        password = password_from(password_env)
    elif password is None:
        password = password_from("MYSQL_PWD", required=False)
    register(password)
    port = parts.get("port", "3306")
    if not port.isdigit():
        raise ToolError(f"not a valid connection string: port {port!r}")
    sslmode = parts.get("sslmode")
    if sslmode and sslmode not in _SSL_MODES:
        raise ToolError(f"not a valid connection string: sslmode {sslmode!r}")
    return replace(
        Endpoint(mariadb=mariadb),
        host=parts.get("host", "localhost"),
        port=int(port),
        user=parts.get("user", "root"),
        password=password or "",
        sslmode=sslmode,
        ssl_ca=parts.get("ssl_ca"),
    )


def parse_version(text: str) -> tuple[int, int]:
    match = re.match(r"(\d+)\.(\d+)", text)
    if not match:
        raise ToolError(f"cannot read the server version {text!r}")
    return int(match[1]), int(match[2])


def find_program(kind: str, mariadb: bool) -> str:
    """The path of the dump or the client program of the right one of the two systems."""
    names = {"dump": ("mysqldump", "mariadb-dump"), "client": ("mysql", "mariadb")}[kind]
    if mariadb:
        try:
            return find_tool(names[1])
        except ToolError:  # MariaDB before 10.4 had only the old names
            return find_tool(names[0])
    return find_tool(names[0])


def program_version(path: str, mariadb: bool) -> tuple[int, int]:
    out = subprocess.run(
        [path, "--version"], env=_program_env(), capture_output=True, text=True, check=True
    ).stdout
    name = Path(path).name
    if ("MariaDB" in out) != mariadb:
        found, wanted = ("MariaDB", "MySQL") if "MariaDB" in out else ("MySQL", "MariaDB")
        raise ToolError(f"{name} on this machine is the one of {found}; install that of {wanted}")
    pattern = r"(\d+\.\d+)\.\d+-MariaDB" if mariadb else r"(?:Distrib|Ver) (\d+\.\d+)\.\d+[ ,-]"
    match = re.search(pattern, out)
    if not match:
        raise ToolError(f"cannot read version of {name}: {out!r}")
    version = parse_version(match[1])
    if not mariadb and version < OLDEST_PROGRAMS:
        raise ToolError(
            f"{name} {match[1]} is too old; use the programs of MySQL 8.0, which work with every "
            "older server as well"
        )
    return version


@contextmanager
def program(
    server: Endpoint,
    args: Sequence[str],
    timeout: float | None,
    *,
    feed: bool = False,
) -> Iterator[tuple[subprocess.Popen, IO[bytes]]]:
    """Run a client program, connected to `server`, and stop it whatever happens.

    Gives the process and a file with what it prints as errors. On the way out, a program that
    failed becomes a ToolError, unless the caller has already raised something.
    """
    name = Path(args[0]).name
    stopped = threading.Event()
    with server.option_file() as options, tempfile.TemporaryFile() as errors:
        # The option file has to come first.
        cmd = [args[0], f"--defaults-file=/dev/fd/{options}", *args[1:]]
        log.debug("running %s", mask(" ".join(cmd)))
        proc = subprocess.Popen(
            cmd,
            env=server.env(),
            stdin=subprocess.PIPE if feed else subprocess.DEVNULL,
            stdout=subprocess.DEVNULL if feed else subprocess.PIPE,
            stderr=errors,
            bufsize=1024 * 1024,
            pass_fds=[options],
        )

        def stop() -> None:
            stopped.set()
            proc.kill()

        timer = threading.Timer(timeout, stop) if timeout else None
        if timer:
            timer.daemon = True
            timer.start()
        try:
            yield proc, errors
            if proc.stdin:
                proc.stdin.close()  # the end of the input
            code = proc.wait()
        except BrokenPipeError:  # it ended before it had read everything; its errors say why
            code = proc.wait() or 1
        finally:
            if timer:
                timer.cancel()
            proc.kill()
            proc.wait()
            for pipe in (proc.stdin, proc.stdout):
                if pipe:
                    try:
                        pipe.close()
                    except OSError:
                        pass
        if stopped.is_set():
            raise ToolError(f"{name} was stopped after {timeout:g} seconds (timeout)")
        if code != 0:
            text = error_text(errors, last=True)
            raise ToolError(f"{name} failed (exit {code}): {text[-2000:]}", text)


def error_text(errors: IO[bytes], limit: int = 200_000, last: bool = False) -> str:
    """What a program has said, from its beginning, or the last part of it."""
    size = errors.seek(0, 2)
    errors.seek(max(0, size - limit) if last else 0)
    return mask(errors.read(limit).decode(errors="replace").strip())
