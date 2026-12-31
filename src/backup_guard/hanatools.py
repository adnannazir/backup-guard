"""Talking to SAP HANA, through SAP's own hdbcli package."""

from __future__ import annotations

import logging
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import Any

from .config import SourceConfig
from .secrets import mask, register
from .shared import SharedFolder, parse_target, shared_folder
from .tools import ToolError, password_from

log = logging.getLogger(__name__)

_KEYS = {
    "host",
    "port",
    "user",
    "password",
    "tenant_user",
    "tenant_password",
    "server_dir",
    "local_dir",
    "sslmode",
    "ssl_ca",
}
_TLS = ("require", "verify-ca", "verify-full")
SYSTEM_DATABASE = "SYSTEMDB"


class HanaFailed(ToolError):
    """The server refused something. `code` is the number of its error."""

    def __init__(self, message: str, code: int = 0) -> None:
        super().__init__(message)
        self.code = code


def _driver() -> Any:
    try:
        from hdbcli import dbapi
    except ImportError:
        raise ToolError(
            "SAP HANA needs SAP's hdbcli package, which has its own license and is not part of "
            "backup-guard[all]: https://github.com/adnannazir/backup-guard/blob/main/docs/hana.md"
            "#installing-saps-driver"
        ) from None
    return dbapi


def driver_version() -> str:
    _driver()
    import hdbcli

    return f"hdbcli {hdbcli.__version__}"


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def text(value: str) -> str:
    """A string constant."""
    return "'" + value.replace("'", "''") + "'"


def tenant_name(name: str) -> str:
    """Names of tenants are not quoted, so HANA has them in capitals and allows few characters."""
    upper = name.upper()
    if not re.fullmatch(r"[A-Z0-9][A-Z0-9_]{0,252}", upper):
        raise ToolError(f"not a valid name for a tenant database: {name!r}")
    return upper


@contextmanager
def _explained() -> Iterator[None]:
    dbapi = _driver()
    try:
        yield
    except dbapi.Error as exc:
        code = exc.args[0] if exc.args and isinstance(exc.args[0], int) else 0
        said = str(exc.args[1] if len(exc.args) > 1 else exc)
        # The inner parts of the server's file access follow, which help nobody.
        said = re.split(r";?\s*\$\w+\$=", said)[0]
        said = re.sub(r"\s+", " ", mask(said)).strip()
        raise HanaFailed(said, code) from exc


class Connection:
    """A session where every statement stands on its own."""

    def __init__(self, raw: Any) -> None:
        self.raw = raw

    def query(self, sql: str, *values: Any) -> list[tuple]:
        with _explained():
            cursor = self.raw.cursor()
            try:
                cursor.execute(sql, values) if values else cursor.execute(sql)
                return [tuple(row) for row in cursor.fetchall()] if cursor.description else []
            finally:
                cursor.close()

    def one(self, sql: str, *values: Any) -> Any:
        rows = self.query(sql, *values)
        return rows[0][0] if rows else None


@dataclass(frozen=True)
class Endpoint:
    """The system database of a HANA system, and how to get into its tenants."""

    host: str = "localhost"
    port: int = 30013
    user: str = "SYSTEM"
    password: str = ""
    tenant_user: str = "SYSTEM"
    tenant_password: str = ""
    server_dir: str = ""
    local_dir: str = ""
    sslmode: str = "require"
    ssl_ca: str | None = None

    def describe(self) -> str:
        return f"{self.user}@{self.host}:{self.port}/"

    @property
    def folder(self) -> SharedFolder:
        return shared_folder(self.server_dir, self.local_dir)

    def _options(self) -> dict[str, Any]:
        if self.sslmode not in _TLS:
            return {"encrypt": False}
        options: dict[str, Any] = {"encrypt": True}
        options["sslValidateCertificate"] = self.sslmode != "require"
        if self.ssl_ca and self.sslmode != "require":
            options["sslTrustStore"] = self.ssl_ca
            options["sslCryptoProvider"] = "openssl"
        if self.sslmode == "verify-ca":
            options["sslHostNameInCertificate"] = "*"
        return options

    @contextmanager
    def _open(
        self, user: str, password: str, database: str | None, timeout: float | None
    ) -> Iterator[Connection]:
        dbapi = _driver()
        options = self._options()
        if database:
            options["databaseName"] = database
        if timeout:
            options["communicationTimeout"] = int(timeout * 1000)
        with _explained():
            raw = dbapi.connect(
                address=self.host,
                port=self.port,
                user=user,
                password=password,
                autocommit=True,
                connectTimeout=15000,
                **options,
            )
        try:
            yield Connection(raw)
        finally:
            try:
                raw.close()
            except Exception as exc:  # it was lost: that cannot spoil a good result
                log.debug("closing the connection: %s", exc)

    def connect(self, timeout: float | None = None) -> Any:
        """To the system database."""
        return self._open(self.user, self.password, None, timeout)

    def tenant(
        self,
        name: str,
        user: str | None = None,
        password: str | None = None,
        timeout: float | None = None,
    ) -> Any:
        if user is None:
            user, password = self.tenant_user, self.tenant_password
        return self._open(user, password or "", name, timeout)


def _known_sslmode(mode: str | None) -> str:
    """Without a word about it, the connection is encrypted, but nobody checks with whom."""
    if mode in (None, "allow", "prefer"):
        return "require"
    if mode != "disable" and mode not in _TLS:
        raise ToolError(f"not a valid connection string: sslmode {mode!r}")
    return mode


def source_endpoint(source: SourceConfig) -> Endpoint:
    password = password_from(source.password_env or "HANA_PWD", bool(source.password_env)) or ""
    inside = password_from(source.tenant_password_env)
    return Endpoint(
        host=source.host,
        port=source.port,
        user=source.user,
        password=password,
        tenant_user=source.tenant_user or source.user,
        tenant_password=password if inside is None else inside,
        server_dir=source.server_dir or "",
        local_dir=str(source.local_dir or source.server_dir or ""),
        sslmode=_known_sslmode(source.sslmode),
        ssl_ca=str(source.ssl_ca) if source.ssl_ca else None,
    )


def target_endpoint(value: str, password_env: str | None = None) -> Endpoint:
    """Endpoint from 'host=... user=... server_dir=...' or hana://user@host:port?server_dir=..."""
    parts = parse_target(value, ("hana://",), _KEYS)
    password = parts.pop("password", None)
    if password_env:
        password = password_from(password_env)
    elif password is None:
        password = password_from("HANA_PWD", required=False)
    register(password)
    register(parts.get("tenant_password"))
    port = parts.pop("port", "30013")
    if not port.isdigit():
        raise ToolError(f"not a valid connection string: port {port!r}")
    if not parts.get("server_dir"):
        raise ToolError(
            "the connection string needs server_dir, the folder for backup files as the server "
            "sees it, and local_dir when backup-guard sees it under another path"
        )
    parts.setdefault("local_dir", parts["server_dir"])
    parts.setdefault("tenant_user", parts.get("user", "SYSTEM"))
    parts.setdefault("tenant_password", password or "")
    sslmode = _known_sslmode(parts.pop("sslmode", None))
    return replace(Endpoint(), port=int(port), password=password or "", sslmode=sslmode, **parts)
