"""Configuration: one YAML file, checked by pydantic.

Secrets never live in the file. Passwords come from the environment
(a variable you name, or the ones the client programs use). Any value may use
${VAR} or ${VAR:-default} to read from the environment.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

import yaml
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

from . import secrets
from .durations import parse_duration

# Options that would write the dump somewhere else, leave the data out of it, or show a password.
_REFUSED_DUMP_LONG = (
    "--file --format --dbname --jobs --snapshot --schema-only --data-only --section --no-data "
    "--no-schema --statistics-only --enable-row-security --password --host --port --username"
).split()
_REFUSED_DUMP_SHORT = ("-f", "-F", "-d", "-j", "-s", "-a", "-W", "-h", "-p", "-U")

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


class ConfigError(Exception):
    """Raised when the config file is missing or invalid."""


class _Strict(BaseModel):
    # Values may come from ${SECRET} variables, so they must never show up in error messages.
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)


def _check_duration(value: str | None) -> str | None:
    if value is not None:
        parse_duration(value)
    return value


Duration = Annotated[str, AfterValidator(_check_duration)]


# Options of mysqldump that leave the backup complete and readable. A list of what is allowed,
# because the programs of MySQL and MariaDB have many options that quietly change what is saved.
_MYSQLDUMP_ARGS = (
    "--ignore-table --ignore-table-data --ignore-views --skip-routines --skip-events "
    "--skip-triggers --max-allowed-packet --net-buffer-length --skip-extended-insert "
    "--complete-insert --order-by-primary --order-by-size --column-statistics "
    "--compression-algorithms --zstd-compression-level --compress --dump-history "
    "--skip-generated-invisible-primary-key --default-auth --plugin-dir --enable-cleartext-plugin"
).split()

_DEFAULTS = {
    "postgresql": {"port": 5432, "user": "postgres"},
    "mysql": {"port": 3306, "user": "root"},
    "mariadb": {"port": 3306, "user": "root"},
    "oracle": {"port": 1521, "user": "system"},
    "sqlserver": {"port": 1433, "user": "sa"},
    "hana": {"port": 30013, "user": "SYSTEM"},
}
# These servers write their backups themselves, into a folder that backup-guard can see too.
_SHARED_FOLDER = ("sqlserver", "hana")


class SourceConfig(_Strict):
    engine: Literal["postgresql", "mysql", "mariadb", "oracle", "sqlserver", "hana"] = "postgresql"
    host: str = "localhost"
    port: int = Field(
        default=5432,
        description="Default 3306 for MySQL and MariaDB, 1521 for Oracle, 1433 for SQL Server, "
        "30013 for SAP HANA.",
    )
    user: str = Field(
        default="postgres",
        description="Default root for MySQL and MariaDB, system for Oracle, sa for SQL Server, "
        "SYSTEM for SAP HANA.",
    )
    password_env: str | None = Field(
        default=None,
        description="Name of an environment variable holding the password. If unset, PGPASSWORD "
        "or ~/.pgpass is used for PostgreSQL, MYSQL_PWD for MySQL and MariaDB, ORACLE_PWD for "
        "Oracle, MSSQL_PWD for SQL Server, and HANA_PWD for SAP HANA.",
    )
    sslmode: str | None = None
    ssl_ca: Path | None = Field(
        default=None, description="Certificate file to check the server's certificate with."
    )
    maintenance_db: str = "postgres"
    service: str | None = Field(
        default=None, description="Oracle: service name, such as that of a pluggable database."
    )
    directory: str = Field(
        default="DATA_PUMP_DIR",
        pattern=r"^[A-Z0-9_$#]{1,128}$",
        description="Oracle: directory object on the server that exports pass through.",
    )
    server_dir: str | None = Field(
        default=None,
        description="SQL Server and SAP HANA: folder for backup files, as the server sees it.",
    )
    local_dir: Path | None = Field(
        default=None,
        description="The same folder as backup-guard sees it. Default: the same path.",
    )
    tenant_user: str | None = Field(
        default=None, description="SAP HANA: user in the tenant databases. Default: user."
    )
    tenant_password_env: str | None = Field(
        default=None,
        description="SAP HANA: variable with the password of tenant_user. Default: password_env.",
    )
    databases: list[str] | Literal["all"] = "all"
    exclude: list[str] = Field(default_factory=lambda: ["template0", "template1"])

    @model_validator(mode="before")
    @classmethod
    def _defaults_of_the_engine(cls, data: object) -> object:
        if isinstance(data, dict):
            return {**_DEFAULTS.get(str(data.get("engine")), {}), **data}
        return data

    @field_validator("sslmode")
    @classmethod
    def _known_sslmode(cls, value: str | None) -> str | None:
        known = ("disable", "allow", "prefer", "require", "verify-ca", "verify-full")
        if value is not None and value not in known:
            raise ValueError(f"use one of {', '.join(known)}")
        return value

    @property
    def key(self) -> str:
        """Tells the runs of different servers apart when they share a storage folder."""
        where = f"{self.host}:{self.port}"
        return f"{where}/{self.service}" if self.service else where

    @model_validator(mode="after")
    def _service_for_oracle(self) -> SourceConfig:
        if self.engine == "oracle" and not self.service:
            raise ValueError("oracle needs a service, for example service: ORCLPDB1")
        if self.engine != "oracle" and self.service:
            raise ValueError("service is for Oracle only")
        return self

    @model_validator(mode="after")
    def _folder_for_files(self) -> SourceConfig:
        if self.engine in _SHARED_FOLDER:
            if not self.server_dir:
                raise ValueError(
                    f"{self.engine} needs a server_dir, a folder that the server and backup-guard "
                    "both see"
                )
        elif self.server_dir or self.local_dir:
            raise ValueError("server_dir and local_dir are for SQL Server and SAP HANA")
        if self.engine != "hana" and (self.tenant_user or self.tenant_password_env):
            raise ValueError("tenant_user and tenant_password_env are for SAP HANA")
        return self


class EncryptionConfig(_Strict):
    recipients: list[str] = Field(
        default_factory=list, description="Public keys: age1..., ssh-ed25519 ... or ssh-rsa ..."
    )
    recipients_file: Path | None = Field(default=None, description="More of them, one per line.")
    identity_file: Path | None = Field(
        default=None,
        description="Secret key. Only needed to fetch and to test off-site copies; "
        "best kept away from the backup server.",
    )

    @model_validator(mode="after")
    def _someone_can_read_it(self) -> EncryptionConfig:
        if not self.recipients and not self.recipients_file:
            raise ValueError("encryption needs recipients or recipients_file")
        return self

    @property
    def keys(self) -> set[str]:
        """The public keys, without the comments of SSH keys."""
        return {" ".join(text.split()[:2]) for text in self.all_recipients()}

    def all_recipients(self) -> list[str]:
        lines = list(self.recipients)
        if self.recipients_file:
            try:
                lines += self.recipients_file.read_text().splitlines()
            except OSError as exc:
                raise ConfigError(f"cannot read {self.recipients_file}: {exc.strerror}") from None
        return [ln.strip() for ln in lines if ln.strip() and not ln.strip().startswith("#")]


class LocalEncryptionConfig(EncryptionConfig):
    identity_file: Path | None = Field(
        default=None,
        description="Secret key. Backups are made without it. Restore tests need it, and so does "
        "checking what is in a backup, beyond its checksums.",
    )
    work_dir: Path | None = Field(
        default=None,
        description="Files are written here until they are encrypted, for example a RAM disk. "
        "Default: in the storage folder.",
    )


class BackupConfig(_Strict):
    storage: Path
    min_free_space_gb: float = 1.0
    compress: int | str = Field(
        default=6, description="0 to 9 for gzip, or a pg_dump 16+ method such as 'zstd:3' or 'lz4'."
    )
    include_globals: bool = True
    include_role_passwords: bool = Field(
        default=False, description="Save role password hashes too. Needs a superuser."
    )
    timeout: Duration = Field(default="1d", description="Stop a pg_dump that runs longer.")
    lock_timeout: Duration = Field(
        default="10m", description="Give up when a table stays locked by someone else this long."
    )
    reverify_every: Duration | None = Field(
        default="7d", description="`run` re-reads kept backups this often to find damaged files."
    )
    require_mount: Path | None = Field(
        default=None, description="Refuse to run when this folder is not a mounted file system."
    )
    count_rows_max: int = Field(
        default=1_000_000,
        ge=0,
        description="Tables estimated at or below this many rows are counted exactly, inside the "
        "same snapshot pg_dump uses, so restore tests can compare exact numbers. 0 turns it off.",
    )
    pg_dump_args: list[str] = Field(default_factory=list)
    mysqldump_args: list[str] = Field(default_factory=list)
    block_ddl: bool = Field(
        default=False,
        description="MySQL and MariaDB: make schema changes wait while a database is dumped.",
    )
    encryption: LocalEncryptionConfig | None = Field(
        default=None, description="Encrypt the backups on this disk as well, not only off-site."
    )

    @field_validator("compress")
    @classmethod
    def _valid_compress(cls, value: int | str) -> int | str:
        text = str(value)
        if not re.fullmatch(r"\d|(gzip|lz4|zstd|none)(:[a-z0-9=,]+)?", text):
            raise ValueError("use 0 to 9, or a method such as zstd, zstd:3, lz4 or gzip:6")
        return int(text) if text.isdigit() else text

    @field_validator("pg_dump_args")
    @classmethod
    def _safe_dump_args(cls, value: list[str]) -> list[str]:
        for arg in value:
            name = arg.split("=", 1)[0]
            if name.startswith("--"):
                # pg_dump accepts shortened names, so --schema-o means --schema-only.
                refused = name != "--schema" and any(o.startswith(name) for o in _REFUSED_DUMP_LONG)
            else:
                refused = name.startswith(_REFUSED_DUMP_SHORT)
            if refused:
                raise ValueError(f"{name} is not allowed: the backup would be incomplete or lost")
        return value

    @field_validator("mysqldump_args")
    @classmethod
    def _known_dump_args(cls, value: list[str]) -> list[str]:
        for arg in value:
            name = arg.split("=", 1)[0]
            if name not in _MYSQLDUMP_ARGS:
                raise ValueError(
                    f"{name} is not allowed; these are, written in full and with '=' before "
                    f"their value: {' '.join(_MYSQLDUMP_ARGS)}"
                )
        return value


class RetentionConfig(_Strict):
    daily: int = Field(default=7, ge=0)
    weekly: int = Field(default=4, ge=0)
    monthly: int = Field(default=6, ge=0)
    keep_last: int = Field(
        default=1, ge=1, description="Always keep this many newest good runs, whatever their age."
    )

    @model_validator(mode="after")
    def _something_kept(self) -> RetentionConfig:
        if self.daily + self.weekly + self.monthly == 0 and self.keep_last < 1:
            raise ValueError("retention would delete every backup")
        return self


class SqlCheck(_Strict):
    name: str
    sql: str
    database: str


class RestoreTestConfig(_Strict):
    enabled: bool = True
    target: str = Field(
        description="Connection string of a scratch server, such as 'host=scratch-db user=root'. "
        "Restore-test databases are created and dropped there. Never point this at production."
    )
    password_env: str | None = None
    every: Duration = "1d"
    row_count_tolerance: float = Field(default=0.25, ge=0, le=1)
    row_count_min_rows: int = Field(
        default=100, ge=0, description="Tables smaller than this are not compared."
    )
    exact_count_max_rows: int = Field(
        default=5_000_000,
        ge=0,
        description="Tables estimated above this size are not counted exactly after restore.",
    )
    keep_on_failure: bool = False
    timeout: Duration = Field(default="1d", description="Stop a pg_restore that runs longer.")
    allow_same_server: bool = Field(
        default=False, description="Allow a target that is the server being backed up."
    )
    checks: list[SqlCheck] = Field(default_factory=list)


class PhysicalTestConfig(_Strict):
    enabled: bool = True
    every: Duration = "1w"
    work_dir: Path | None = Field(
        default=None,
        description="The copy is unpacked and started here. MySQL and MariaDB are also copied to "
        "here first. Default: inside the storage folder.",
    )
    bin_dir: Path | None = Field(
        default=None,
        description="Folder with the server's programs: postgres, pg_ctl, pg_verifybackup and so "
        "on, or mysqld, or mariadbd and mariadb-backup.",
    )
    start_timeout: Duration = Field(
        default="30m", description="Time allowed for the copy to open, with its WAL replay."
    )
    timeout: Duration = Field(
        default="1d", description="Limit for each checking tool, or for checking all tables."
    )
    checks: list[SqlCheck] = Field(default_factory=list)


class WalConfig(_Strict):
    slot: str = Field(
        default="backup_guard",
        pattern=r"^[a-z0-9_]{1,63}$",
        description="Replication slot on the server. Each backup-guard needs one of its own.",
    )
    compress: int = Field(default=1, ge=1, le=9, description="gzip level.")
    max_lag: Duration = Field(
        default="15m", description="Report a problem when the newest received WAL is older."
    )
    offsite_every: Duration = Field(
        default="5m", description="Copy the unfinished WAL file off-site this often, if it grew."
    )
    restore_test_every: Duration | None = Field(
        default="1w", description="Recover a copy to an exact moment and compare the data."
    )


class BinlogConfig(_Strict):
    server_id: int | None = Field(
        default=None,
        ge=1,
        lt=2**32,
        description="Our number among the replicas of the server. Default: made up, and kept.",
    )
    compress: int = Field(default=1, ge=1, le=9, description="gzip level.")
    max_lag: Duration = Field(
        default="15m", description="Report a problem when the newest received change is older."
    )
    offsite_every: Duration = Field(
        default="5m", description="Copy what is new off-site this often."
    )
    restore_test_every: Duration | None = Field(
        default="1w",
        description="Recover everything on the scratch server to an exact position and compare it.",
    )


class PhysicalConfig(_Strict):
    every: Duration = "1w"
    full_every: Duration | None = Field(
        default=None,
        description="PostgreSQL 17 or newer: copy everything only this often, and in between only "
        "what has changed since the copy before. Default: always everything.",
    )
    compress: int = Field(default=6, ge=0, le=9, description="gzip level, 0 for none.")
    checkpoint: Literal["fast", "spread"] = Field(
        default="spread", description="PostgreSQL only: how fast the server begins the backup."
    )
    max_rate: str | None = Field(
        default=None,
        pattern=r"^\d+[kM]?$",
        description="Transfer limit per second, e.g. 50M. Not for MariaDB.",
    )
    timeout: Duration = "2d"
    retention: RetentionConfig = Field(
        default_factory=lambda: RetentionConfig(keep_last=2, daily=0, weekly=4, monthly=0)
    )
    restore_test: PhysicalTestConfig = Field(default_factory=PhysicalTestConfig)
    wal: WalConfig | None = Field(
        default=None,
        description="PostgreSQL only: also receive all WAL, to recover to any moment.",
    )
    empty_tables: list[str] = Field(
        default_factory=list,
        description="MySQL only: tables that are not InnoDB, as database.table, may come back "
        "without their rows. * stands for anything. Any other such table fails the backup.",
    )

    @model_validator(mode="after")
    def _full_ones_are_rarer(self) -> PhysicalConfig:
        if self.full_every and parse_duration(self.full_every) <= parse_duration(self.every):
            raise ValueError("full_every has to be longer than every")
        return self


class RemoteConfig(_Strict):
    bucket: str = Field(min_length=1)
    prefix: str = Field(default="backup-guard", description="Folder inside the bucket.")
    endpoint_url: str | None = Field(
        default=None, description="For anything but AWS, e.g. https://minio.example.com:9000"
    )
    region: str | None = None
    access_key_env: str | None = Field(
        default=None,
        description="Variable with the access key. Without it, boto3 looks in its usual places.",
    )
    secret_key_env: str | None = None
    session_token_env: str | None = None
    path_style: bool = Field(default=False, description="Needed by most self-hosted servers.")
    ca_bundle: Path | None = None
    storage_class: str | None = Field(default=None, description="e.g. STANDARD_IA")
    sse: Literal["AES256", "aws:kms"] | None = Field(
        default=None, description="Encryption by the storage service, on top of `encryption`."
    )
    sse_kms_key_id: str | None = None
    checksums: bool = Field(
        default=True, description="Send SHA-256 checksums. Turn off for servers that refuse them."
    )
    encryption: EncryptionConfig | None = Field(
        default=None, description="Default: same as `backup.encryption`."
    )
    prune: bool = Field(
        default=True, description="Off: never delete off-site, for keys that may not delete."
    )
    retention: RetentionConfig | None = Field(
        default=None, description="For off-site logical backups. Default: same as `retention`."
    )
    physical_retention: RetentionConfig | None = Field(
        default=None, description="Default: same as `physical.retention`."
    )
    restore_test_every: Duration | None = Field(
        default=None, description="Also fetch the newest off-site copy and restore-test it."
    )

    @model_validator(mode="after")
    def _keys_come_in_pairs(self) -> RemoteConfig:
        if bool(self.access_key_env) != bool(self.secret_key_env):
            raise ValueError("give both access_key_env and secret_key_env, or neither")
        return self


class EmailConfig(_Strict):
    smtp_host: str
    smtp_port: int = 25
    starttls: bool = False
    ssl: bool = False
    username: str | None = None
    password_env: str | None = None
    sender: str = "backup-guard@localhost"
    to: list[str]


class SlackConfig(_Strict):
    webhook_url: str | None = None
    webhook_env: str | None = None

    @model_validator(mode="after")
    def _one_source(self) -> SlackConfig:
        if not (self.webhook_url or self.webhook_env):
            raise ValueError("slack needs webhook_url or webhook_env")
        return self


class WebhookConfig(_Strict):
    url: str
    headers: dict[str, str] = Field(default_factory=dict)


class PingConfig(_Strict):
    url: str = Field(description="healthchecks.io-style URL; '/fail' is added on failure.")


class AlertsConfig(_Strict):
    email: EmailConfig | None = None
    slack: SlackConfig | None = None
    webhook: WebhookConfig | None = None
    ping: PingConfig | None = None
    notify_on_success: bool = False
    stale_after_hours: float = Field(default=26, gt=0)
    label: str = Field(default="", description="Shown in alerts, e.g. 'shop-prod'.")


class MetricsConfig(_Strict):
    textfile: Path | None = Field(
        default=None, description="Write here after every run, for node_exporter."
    )
    listen: str | None = Field(
        default=None,
        pattern=r"^(\[[0-9a-fA-F:]+\]|[^:\s]*):\d{1,5}$",
        description="host:port for /metrics and /healthz while `backup-guard schedule` runs.",
    )


class ScheduleConfig(_Strict):
    at: str | None = Field(
        default=None,
        pattern=r"^([01]\d|2[0-3]):[0-5]\d$",
        description="Start the cycle at this time of day, e.g. '02:15', instead of backup_every.",
    )
    timezone: str = Field(default="UTC", description="Time zone of `at`, e.g. Europe/Berlin.")
    backup_every: Duration = "1d"
    report_path: Path | None = None

    @field_validator("timezone")
    @classmethod
    def _valid_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (KeyError, ValueError, OSError):
            raise ValueError("not a known time zone") from None
        return value


class Config(_Strict):
    source: SourceConfig = Field(default_factory=SourceConfig)
    backup: BackupConfig
    logical: bool = Field(default=True, description="Take a dump of each database.")
    retention: RetentionConfig = Field(default_factory=RetentionConfig)
    restore_test: RestoreTestConfig | None = None
    physical: PhysicalConfig | None = Field(
        default=None,
        description="Also copy the files of the whole server, which restores much faster. Not for "
        "Oracle.",
    )
    binlog: BinlogConfig | None = Field(
        default=None,
        description="MySQL and MariaDB: also receive the binary log, to recover to any moment.",
    )
    remote: RemoteConfig | None = Field(default=None, description="Off-site copy in S3 storage.")
    alerts: AlertsConfig = Field(default_factory=AlertsConfig)
    schedule: ScheduleConfig = Field(default_factory=ScheduleConfig)
    metrics: MetricsConfig = Field(default_factory=MetricsConfig)

    @model_validator(mode="after")
    def _something_to_do(self) -> Config:
        if not self.logical and not self.physical:
            raise ValueError("logical is off and physical is not configured: nothing to back up")
        return self

    @model_validator(mode="after")
    def _options_fit_the_engine(self) -> Config:
        backup = self.backup
        if self.binlog and self.source.engine not in ("mysql", "mariadb"):
            raise ValueError("binlog is for MySQL and MariaDB; for PostgreSQL, see physical.wal")
        if self.source.engine == "postgresql":
            if backup.mysqldump_args or backup.block_ddl:
                raise ValueError(
                    "backup.mysqldump_args and backup.block_ddl are for MySQL and MariaDB"
                )
            if self.physical and self.physical.empty_tables:
                raise ValueError("physical.empty_tables is for MySQL")
            return self
        if self.physical:
            self._check_server_copies(self.physical)
        if backup.pg_dump_args:
            raise ValueError("backup.pg_dump_args is for PostgreSQL")
        if not isinstance(backup.compress, int):
            raise ValueError("backup.compress has to be 0 to 9 for this engine")
        mine = self.source.engine in ("mysql", "mariadb")
        if not mine and (backup.mysqldump_args or backup.block_ddl):
            raise ValueError("backup.mysqldump_args and backup.block_ddl are for MySQL and MariaDB")
        return self

    def _check_server_copies(self, physical: PhysicalConfig) -> None:
        engine, source = self.source.engine, self.source
        if engine == "oracle":
            raise ValueError("physical backups are not for Oracle")
        if engine in _SHARED_FOLDER:
            raise ValueError(
                "physical is not for SQL Server and SAP HANA; their backups always are"
            )
        if physical.wal:
            raise ValueError("physical.wal is for PostgreSQL; for this engine, see binlog")
        if physical.full_every:
            raise ValueError("physical.full_every is for PostgreSQL")
        if "checkpoint" in physical.model_fields_set:
            raise ValueError("physical.checkpoint is for PostgreSQL")
        if engine == "mariadb":
            if physical.max_rate or physical.empty_tables:
                raise ValueError("physical.max_rate and physical.empty_tables are not for MariaDB")
            return
        if source.host.startswith("/"):
            raise ValueError("physical backups of MySQL need its host and port, not a socket")
        if source.sslmode == "verify-full":
            raise ValueError(
                "MySQL cannot check the host name while it copies itself, so physical backups do "
                "not work with sslmode verify-full; verify-ca is the strictest one"
            )

    @model_validator(mode="after")
    def _keys_fit_together(self) -> Config:
        enc, remote = self.backup.encryption, self.remote
        if enc is None:
            return self
        if not enc.identity_file:
            needing = {
                "restore_test.enabled": self.logical
                and self.restore_test
                and self.restore_test.enabled,
                "physical.restore_test.enabled": self.physical
                and self.physical.restore_test.enabled,
            }
            if names := [name for name, on in needing.items() if on]:
                raise ValueError(
                    "restore tests have to read the encrypted backups: set "
                    "backup.encryption.identity_file, or turn the tests off with "
                    f"{' and '.join(f'{name}: false' for name in names)}"
                )
        if remote and remote.encryption and remote.encryption.keys != enc.keys:
            raise ValueError(
                "remote.encryption and backup.encryption have to name the same public keys, "
                "because files that are encrypted here go off-site as they are; leave "
                "remote.encryption out to use the same ones"
            )
        return self

    @property
    def offsite_encryption(self) -> EncryptionConfig | None:
        """What protects the off-site copies: their own setting, or that of the local ones."""
        return (self.remote.encryption if self.remote else None) or self.backup.encryption

    @property
    def wal(self) -> WalConfig | None:
        return self.physical.wal if self.physical else None

    @property
    def log(self) -> WalConfig | BinlogConfig | None:
        """What is received between backups, whatever the server calls it."""
        return self.wal or self.binlog

    @property
    def log_kind(self) -> str:
        """The kind of backup that has to be made again when there is a hole in the log."""
        return "physical" if self.wal or not self.logical else "logical"

    @property
    def moment_kinds(self) -> list[str]:
        """The kinds of backup from which a recovery to an exact moment can be tested."""
        logical = self.binlog and self.logical and self.restore_test and self.restore_test.enabled
        physical = self.log and self.physical and self.physical.restore_test.enabled
        return ["logical"] * bool(logical) + ["physical"] * bool(physical)

    @property
    def recovery_test_every(self) -> str | None:
        """How often to test a recovery to an exact moment. None: never."""
        return self.log.restore_test_every if self.log and self.moment_kinds else None

    @property
    def kinds(self) -> list[str]:
        """The kinds of backup this config takes."""
        return ["logical"] * self.logical + ["physical"] * bool(self.physical)

    def retention_for(self, kind: str) -> RetentionConfig:
        if kind == "physical":
            return (self.physical or PhysicalConfig()).retention
        return self.retention


def expand_env(value: object) -> object:
    """Replace ${VAR} and ${VAR:-default} in every string of a loaded YAML tree."""
    if isinstance(value, str):

        def _sub(match: re.Match[str]) -> str:
            name, default = match.group(1), match.group(2)
            if name in os.environ:
                return os.environ[name]
            if default is not None:
                return default
            raise ConfigError(f"environment variable {name} is not set")

        return _ENV_PATTERN.sub(_sub, value)
    if isinstance(value, list):
        return [expand_env(v) for v in value]
    if isinstance(value, dict):
        return {k: expand_env(v) for k, v in value.items()}
    return value


def _register_secrets(cfg: Config) -> None:
    alerts = cfg.alerts
    secrets.register_env(cfg.source.password_env)
    if cfg.restore_test:
        secrets.register_env(cfg.restore_test.password_env)
    if cfg.remote:
        secrets.register_env(cfg.remote.access_key_env)
        secrets.register_env(cfg.remote.secret_key_env)
        secrets.register_env(cfg.remote.session_token_env)
    if alerts.email:
        secrets.register_env(alerts.email.password_env)
    if alerts.slack:
        secrets.register_env(alerts.slack.webhook_env)
        secrets.register(alerts.slack.webhook_url)
    if alerts.webhook:
        for value in alerts.webhook.headers.values():
            secrets.register(value)
    if alerts.ping:
        secrets.register(alerts.ping.url)


def load_config(path: str | Path) -> Config:
    path = Path(path)
    if not path.is_file():
        raise ConfigError(f"config file not found: {path}")
    try:
        raw = yaml.safe_load(path.read_text()) or {}
    except yaml.YAMLError as exc:
        raise ConfigError(f"{path}: not valid YAML: {exc}") from exc
    try:
        cfg = Config.model_validate(expand_env(raw))
    except ValidationError as exc:
        lines = [
            f"{'.'.join(str(part) for part in err['loc']) or 'config'}: {err['msg']}"
            for err in exc.errors(include_url=False, include_input=False, include_context=False)
        ]
        raise ConfigError(f"{path}: " + "; ".join(lines)) from None
    _register_secrets(cfg)
    return cfg
