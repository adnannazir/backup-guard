"""Talking to SQL Server, through python-tds. No client software of Microsoft is needed."""

from __future__ import annotations

import ipaddress
import logging
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from importlib import metadata
from pathlib import Path
from typing import Any

from .config import SourceConfig
from .secrets import mask, register
from .shared import SharedFolder, parse_target, shared_folder
from .tools import ToolError, part_of, password_from

log = logging.getLogger(__name__)

_KEYS = {"host", "port", "user", "password", "server_dir", "local_dir", "sslmode", "ssl_ca"}
_TLS = ("require", "verify-ca", "verify-full")
_LONG = 10 * 365 * 86400  # seconds, for statements that may take as long as they need


class ServerFailed(ToolError):
    """The server refused something. `codes` holds the numbers of all its messages."""

    def __init__(self, message: str, codes: tuple[int, ...] = ()) -> None:
        super().__init__(message)
        self.codes = codes


def _driver() -> Any:
    try:
        import pytds
    except ImportError:
        raise ToolError(
            f"SQL Server needs the python-tds package. {part_of('sqlserver')}"
        ) from None
    logging.getLogger("pytds").setLevel(logging.WARNING)  # it tells about every statement
    return pytds


def driver_version() -> str:
    _driver()
    return f"python-tds {metadata.version('python-tds')}"


def quote(name: str) -> str:
    return "[" + name.replace("]", "]]") + "]"


def text(value: str) -> str:
    """A string constant."""
    return "N'" + value.replace("'", "''") + "'"


def _names_in(certificate: Any) -> tuple[list[str], list[Any]]:
    from cryptography import x509

    parsed = certificate.to_cryptography()
    try:
        found = parsed.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
        return found.get_values_for_type(x509.DNSName), found.get_values_for_type(x509.IPAddress)
    except x509.ExtensionNotFound:
        common = parsed.subject.get_attributes_for_oid(x509.NameOID.COMMON_NAME)
        return [str(a.value) for a in common], []


def is_for_host(certificate: Any, host: str) -> bool:
    names, addresses = _names_in(certificate)
    try:
        return ipaddress.ip_address(host) in addresses
    except ValueError:
        pass
    host = host.lower().rstrip(".")
    for name in (n.lower() for n in names):
        if name == host or (name.startswith("*.") and host.partition(".")[2] == name[2:]):
            return True
    return False


def tls_context(sslmode: str, ssl_ca: str | None, host: str) -> Any:
    try:
        from OpenSSL import SSL
    except ImportError:
        raise ToolError(f"TLS needs the pyOpenSSL package. {part_of('sqlserver')}") from None
    context = SSL.Context(SSL.TLS_CLIENT_METHOD)
    context.set_min_proto_version(SSL.TLS1_2_VERSION)
    context.set_max_proto_version(SSL.TLS1_2_VERSION)  # what TDS 7 was made for
    if sslmode == "require":
        context.set_verify(SSL.VERIFY_NONE, lambda *_: True)
        return context
    try:
        if ssl_ca:
            context.load_verify_locations(ssl_ca)
        else:
            context.set_default_verify_paths()
    except SSL.Error:
        raise ToolError(f"cannot read the certificates in {ssl_ca}") from None

    def look(_: Any, certificate: Any, __: int, depth: int, good: int) -> bool:
        if good and depth == 0 and sslmode == "verify-full":
            return is_for_host(certificate, host)
        return bool(good)

    context.set_verify(SSL.VERIFY_PEER, look)
    return context


@contextmanager
def _explained(cursor: Any = None) -> Iterator[None]:
    """Turn the driver's errors into ours, with every message that the server sent."""
    pytds = _driver()
    try:
        from OpenSSL.SSL import Error as TlsError
    except ImportError:
        TlsError = ()  # type: ignore[assignment,misc]
    try:
        yield
    except (pytds.Error, TimeoutError, OSError, TlsError) as exc:
        messages = [m for _, m in (getattr(cursor, "messages", None) or ())]
        codes = tuple(getattr(m, "number", 0) or 0 for m in [*messages, exc])
        if isinstance(exc, TimeoutError):
            detail = "no answer in time"
        elif isinstance(exc, TlsError):
            detail = "the server's certificate is not trusted, or is for another host name"
            if "certificate verify failed" not in str(exc):
                detail = f"TLS: {exc}"
        else:
            detail = str(exc.args[0]) if exc.args else str(exc)
        raise ServerFailed(re.sub(r"\s+", " ", mask(detail)).strip(), codes) from exc


class Connection:
    """A session without transactions, since backups and restores are not allowed inside one."""

    def __init__(self, raw: Any) -> None:
        self.raw = raw

    def query(self, sql: str, *values: Any) -> list[tuple]:
        """The rows of all results together. An error in any of them is raised."""
        rows: list[tuple] = []
        with self.raw.cursor() as cursor, _explained(cursor):
            cursor.execute(sql, values) if values else cursor.execute(sql)
            while True:
                if cursor.description:
                    rows += [tuple(row) for row in cursor.fetchall()]
                # A backup reports its progress in messages, and an error can come after them.
                if not cursor.nextset():
                    return rows

    def records(self, sql: str) -> list[dict[str, Any]]:
        """Rows with the names of their columns, which differ between versions."""
        with self.raw.cursor() as cursor, _explained(cursor):
            cursor.execute(sql)
            names = [column[0] for column in cursor.description or ()]
            rows = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
            while cursor.nextset():
                pass
            return rows

    def one(self, sql: str, *values: Any) -> Any:
        rows = self.query(sql, *values)
        return rows[0][0] if rows else None


@dataclass(frozen=True)
class Endpoint:
    host: str = "localhost"
    port: int = 1433
    user: str = "sa"
    password: str = ""
    server_dir: str = ""
    local_dir: str = ""
    sslmode: str = "require"
    ssl_ca: str | None = None

    def describe(self) -> str:
        return f"{self.user}@{self.host}:{self.port}/"

    @property
    def folder(self) -> SharedFolder:
        return shared_folder(self.server_dir, self.local_dir)

    @contextmanager
    def connect(self, database: str = "master", timeout: float | None = None) -> Iterator[Any]:
        pytds = _driver()
        options: dict[str, Any] = {}
        if self.sslmode in _TLS:
            context = tls_context(self.sslmode, self.ssl_ca, self.host)
            # The driver only knows how to make one kind of context, from a file.
            pytds.tls.create_context = lambda _: context
            options = {"cafile": "-", "validate_host": False}
        with _explained():
            raw = pytds.connect(
                dsn=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
                database=database,
                autocommit=True,
                timeout=timeout or _LONG,
                login_timeout=15,
                appname="backup-guard",
                **options,
            )
        try:
            yield Connection(raw)
        finally:
            try:
                raw.close()
            except Exception as exc:  # it was lost: that cannot spoil a good result
                log.debug("closing the connection: %s", exc)


def _known_sslmode(mode: str | None) -> str:
    """Without a word about it, the connection is encrypted, but nobody checks with whom."""
    if mode in (None, "allow", "prefer"):
        return "require"
    if mode != "disable" and mode not in _TLS:
        raise ToolError(f"not a valid connection string: sslmode {mode!r}")
    return mode


def source_endpoint(source: SourceConfig) -> Endpoint:
    password = password_from(source.password_env or "MSSQL_PWD", bool(source.password_env))
    return Endpoint(
        host=source.host,
        port=source.port,
        user=source.user,
        password=password or "",
        server_dir=source.server_dir or "",
        local_dir=str(source.local_dir or source.server_dir or ""),
        sslmode=_known_sslmode(source.sslmode),
        ssl_ca=str(source.ssl_ca) if source.ssl_ca else None,
    )


def target_endpoint(value: str, password_env: str | None = None) -> Endpoint:
    """Endpoint from 'host=... user=... server_dir=...' or sqlserver://user@host:port."""
    parts = parse_target(value, ("sqlserver://", "mssql://"), _KEYS)
    password = parts.pop("password", None)
    if password_env:
        password = password_from(password_env)
    elif password is None:
        password = password_from("MSSQL_PWD", required=False)
    register(password)
    port = parts.pop("port", "1433")
    if not port.isdigit():
        raise ToolError(f"not a valid connection string: port {port!r}")
    if not parts.get("server_dir"):
        raise ToolError(
            "the connection string needs server_dir, the folder for backup files as the server "
            "sees it, and local_dir when backup-guard sees it under another path"
        )
    parts.setdefault("local_dir", parts["server_dir"])
    sslmode = _known_sslmode(parts.pop("sslmode", None))
    if parts.get("ssl_ca") and not Path(parts["ssl_ca"]).is_file():
        raise ToolError(f"cannot read the certificates in {parts['ssl_ca']}")
    return replace(Endpoint(), port=int(port), password=password or "", sslmode=sslmode, **parts)
