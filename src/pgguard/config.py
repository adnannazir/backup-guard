"""Configuration: one YAML file, checked by pydantic.

Secrets never live in the file. Passwords come from the environment
(PGPASSWORD, a variable you name, or ~/.pgpass). Any value may use
${VAR} or ${VAR:-default} to read from the environment.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Literal

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

from . import secrets
from .durations import parse_duration

_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}")


class ConfigError(Exception):
    """Raised when the config file is missing or invalid."""


class _Strict(BaseModel):
    # Values may come from ${SECRET} variables, so they must never show up in error messages.
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)


class SourceConfig(_Strict):
    host: str = "localhost"
    port: int = 5432
    user: str = "postgres"
    password_env: str | None = Field(
        default=None,
        description="Name of an environment variable holding the password. "
        "If unset, libpq falls back to PGPASSWORD or ~/.pgpass.",
    )
    sslmode: str | None = None
    maintenance_db: str = "postgres"
    databases: list[str] | Literal["all"] = "all"
    exclude: list[str] = Field(default_factory=lambda: ["template0", "template1"])


class BackupConfig(_Strict):
    storage: Path
    min_free_space_gb: float = 1.0
    compress: int = Field(default=6, ge=0, le=9)
    include_globals: bool = True
    count_rows_max: int = Field(
        default=1_000_000,
        ge=0,
        description="Tables estimated at or below this many rows are counted exactly, inside the "
        "same snapshot pg_dump uses, so restore tests can compare exact numbers. 0 turns it off.",
    )
    pg_dump_args: list[str] = Field(default_factory=list)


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
        description="libpq connection string of a scratch PostgreSQL server. "
        "Restore-test databases are created and dropped there. Never point this at production."
    )
    password_env: str | None = None
    every: str = "1d"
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
    checks: list[SqlCheck] = Field(default_factory=list)

    @field_validator("every")
    @classmethod
    def _valid_every(cls, value: str) -> str:
        parse_duration(value)
        return value


class EmailConfig(_Strict):
    smtp_host: str
    smtp_port: int = 25
    starttls: bool = False
    ssl: bool = False
    username: str | None = None
    password_env: str | None = None
    sender: str = "pgguard@localhost"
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


class ScheduleConfig(_Strict):
    backup_every: str = "1d"
    report_path: Path | None = None

    @field_validator("backup_every")
    @classmethod
    def _valid_every(cls, value: str) -> str:
        parse_duration(value)
        return value


class Config(_Strict):
    source: SourceConfig = Field(default_factory=SourceConfig)
    backup: BackupConfig
    retention: RetentionConfig = Field(default_factory=RetentionConfig)
    restore_test: RestoreTestConfig | None = None
    alerts: AlertsConfig = Field(default_factory=AlertsConfig)
    schedule: ScheduleConfig = Field(default_factory=ScheduleConfig)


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
