"""What backup-guard needs from a database system.

Everything else (runs, manifests, retention, off-site copies, alerts, reports) is the same for
all of them. `engine_for("mysql")` returns the one to use; a run remembers its engine in its
manifest, so backups can be restored without the config file.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .tools import ToolError

if TYPE_CHECKING:
    from .config import Config, SourceConfig

Finding = tuple[bool, str]
Row = tuple[Any, ...]


class DatabaseExists(Exception):
    """The database that should be created is already there. Nothing was changed."""


@dataclass
class Loaded:
    """What happened while a dump was loaded, apart from errors, which are raised."""

    note: str = ""
    # Objects that cannot exist on a server without the other databases, for example {"views": 1}.
    left_out: dict[str, int] = field(default_factory=dict)


class Engine(ABC):
    name: str
    title: str
    load_tool: str  # the program that loads a dump, as shown in the checks of a restore test
    object_label: str
    oldest_scratch: tuple[int, ...]
    parallel_restore = False
    restore_hint = ""

    # -- connections

    @abstractmethod
    def source(self, source: SourceConfig) -> Any:
        """The endpoint of the server to back up."""

    @abstractmethod
    def target(self, text: str, password_env: str | None = None) -> Any:
        """The endpoint for a connection string."""

    @abstractmethod
    def version(self, server: Any) -> tuple[tuple[int, ...], str]:
        """The version as numbers that can be compared, and as the server writes it."""

    @abstractmethod
    def identity(self, server: Any) -> Any:
        """Tells two servers apart, whatever names and addresses are used to reach them."""

    def same_server(self, one: Any, other: Any) -> bool:
        return one == other

    # -- backing up

    @abstractmethod
    def check_client(self, server_version: tuple[int, ...]) -> int | str:
        """The version of the dump program. Raises ToolError when it does not fit the server."""

    def begin_run(self, server: Any, cfg: Config) -> dict[str, Any]:
        """Before anything else is read: facts about the whole run, for its manifest."""
        return {}

    @abstractmethod
    def databases(self, server: Any, exclude: list[str]) -> list[str]: ...

    @abstractmethod
    def dump_suffix(self, cfg: Config) -> str: ...

    @abstractmethod
    def dump_globals(self, server: Any, out: Path, cfg: Config) -> None: ...

    @abstractmethod
    def dump_database(self, server: Any, database: str, out: Path, cfg: Config) -> dict[str, Any]:
        """Write the dump and return what a restore of it must bring back."""

    # -- reading files, without a server

    @abstractmethod
    def dump_problem(self, path: Path, entry: dict[str, Any]) -> str | None: ...

    @abstractmethod
    def globals_problem(self, path: Path) -> str | None: ...

    # -- restoring

    @abstractmethod
    def create_database(self, server: Any, name: str, settings: dict[str, str]) -> str:
        """Create an empty database. Returns a note when it could not be exactly like the original.

        Raises DatabaseExists.
        """

    @abstractmethod
    def drop_database(self, server: Any, name: str) -> None: ...

    @abstractmethod
    def load(
        self,
        server: Any,
        name: str,
        path: Path,
        entry: dict[str, Any],
        *,
        timeout: float | None = None,
        jobs: int = 1,
        keep_owners: bool = True,
        scratch: bool = False,
    ) -> Loaded:
        """Load a dump into an empty database. Raises ToolError when anything went wrong."""

    # -- looking into a restored database

    @abstractmethod
    def tables(self, server: Any, name: str) -> set[str]: ...

    @abstractmethod
    def row_counter(self, server: Any, name: str) -> AbstractContextManager[Callable[[str], int]]:
        """A function that counts the rows of one of tables()."""

    @abstractmethod
    def objects(self, server: Any, name: str) -> dict[str, int]:
        """How many indexes, constraints, views and so on there are."""

    @abstractmethod
    def fetch_one(self, server: Any, name: str, sql: str) -> Row | None: ...

    @abstractmethod
    def analyze(self, server: Any, name: str) -> None: ...

    # -- doctor

    @abstractmethod
    def tool_findings(self, cfg: Config) -> list[Finding]: ...

    @abstractmethod
    def source_findings(self, cfg: Config) -> list[Finding]: ...

    def scratch_findings(self, source: Any, scratch: Any) -> list[Finding]:
        return []


def engine_for(name: str | None) -> Engine:
    if name in (None, "postgresql"):
        from .postgres import Postgres

        return Postgres()
    if name in ("mysql", "mariadb"):
        from .mysql import MySQL

        return MySQL(mariadb=name == "mariadb")
    if name == "oracle":
        from .oracle import Oracle

        return Oracle()
    if name == "sqlserver":
        from .sqlserver import SQLServer

        return SQLServer()
    if name == "hana":
        from .hana import Hana

        return Hana()
    raise ToolError(f"this version of backup-guard does not know {name} backups")
