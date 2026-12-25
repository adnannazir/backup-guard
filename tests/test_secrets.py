"""Nothing secret may reach a command line, a log, an alert, an error message or a web page."""

import logging
import os
import stat
from datetime import datetime, timezone
from unittest import mock

import pytest

from backup_guard import secrets
from backup_guard.alerts import Event, notify
from backup_guard.config import AlertsConfig, Config, ConfigError, load_config
from backup_guard.manifest import write_json_atomic
from backup_guard.pgtools import target_endpoint
from backup_guard.report import render_html, write_report
from backup_guard.secrets import mask
from backup_guard.status import check_health
from backup_guard.tools import ToolError, run_tool

from .conftest import make_run

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _clean():
    secrets.reset()
    yield
    secrets.reset()


@pytest.mark.parametrize(
    "conninfo",
    ["host=db user=u password=hunter22", "postgresql://u:hunter22@db:5432/postgres"],
)
def test_password_never_reaches_the_command_line(conninfo):
    endpoint = target_endpoint(conninfo).for_db("shop")
    assert "hunter22" not in endpoint.conninfo
    assert endpoint.password == "hunter22"
    assert endpoint.env()["PGPASSWORD"] == "hunter22"


def test_named_password_variable_wins(monkeypatch):
    monkeypatch.setenv("SCRATCH_PW", "from-the-env")
    assert target_endpoint("host=db password=inline-one", "SCRATCH_PW").password == "from-the-env"


def test_bad_connection_string_does_not_leak():
    with pytest.raises(ToolError) as err:
        target_endpoint("host=db password=hunter22 nonsense")
    assert "hunter22" not in str(err.value)


@pytest.mark.parametrize(
    "text",
    [
        "host=db password=hunter22 user=x",
        "password = 'hunter22' host=db",
        "PASSWORD='it\\'s hunter22'",
        "postgresql://app:hunter22@db:5432/shop",
        "postgres://app:p@ss-hunter22@db/shop",
        "https://user:hunter22@hooks.example.com/x",
        "postgresql://db/shop?user=a&password=hunter22&sslmode=require",
    ],
)
def test_mask(text):
    assert "hunter22" not in mask(text)
    assert "***" in mask(text)


def test_registered_values_are_masked_in_logs(caplog):
    secrets.register("s3cr3t-token")
    logger = logging.getLogger("backup-guard.test")
    caplog.handler.addFilter(flt := secrets.MaskFilter())
    try:
        logger.error("got %s", "s3cr3t-token")
    finally:
        caplog.handler.removeFilter(flt)
    assert "s3cr3t-token" not in caplog.text


def test_config_errors_do_not_show_values(tmp_path, monkeypatch):
    monkeypatch.setenv("TOKEN", "hunter22")
    path = tmp_path / "c.yml"
    path.write_text(
        "backup: {storage: /tmp/x}\nalerts: {webhook: {url: http://x, headers: '${TOKEN}'}}\n"
    )
    with pytest.raises(ConfigError) as err:
        load_config(path)
    assert "hunter22" not in str(err.value)
    assert "alerts.webhook.headers" in str(err.value)


def test_client_tools_do_not_get_unrelated_secrets(tmp_path, monkeypatch):
    monkeypatch.setenv("SMTP_PASSWORD", "mail-secret")
    path = tmp_path / "c.yml"
    path.write_text(
        "backup: {storage: /tmp/x}\n"
        "alerts: {email: {smtp_host: x, to: [a@example.com], password_env: SMTP_PASSWORD}}\n"
    )
    load_config(path)
    tool = tmp_path / "show-env"
    tool.write_text("#!/bin/sh\nenv\n")
    tool.chmod(0o755)
    out = run_tool([str(tool)], target_endpoint("host=db password=hunter22"))
    assert "PGPASSWORD=hunter22" in out
    assert "mail-secret" not in out


def test_alerts_are_masked_and_stay_on_one_subject_line():
    secrets.register("s3cr3t-token")
    cfg = AlertsConfig(webhook={"url": "http://hooks.invalid/x"}, label="shop\nprod")
    with mock.patch("backup_guard.alerts.webhook.post_json") as post:
        notify(cfg, Event("backup", False, "failed: s3cr3t-token", ["password=hunter22"]))
    payload = str(post.call_args.args[1])
    assert "s3cr3t-token" not in payload and "hunter22" not in payload
    assert "\n" not in post.call_args.args[1]["subject"]


def test_slack_text_is_escaped():
    cfg = AlertsConfig(slack={"webhook_url": "https://hooks.slack.invalid/x"})
    with mock.patch("backup_guard.alerts.slack.post_json") as post:
        notify(cfg, Event("backup", False, "backup failed", ["<!channel>: boom"]))
    assert "<!channel>" not in post.call_args.args[1]["text"]


def test_report_escapes_html_and_a_web_server_can_read_it(storage, tmp_path):
    run = make_run(storage, NOW, status="failed", verify_ok=None)
    run.data["errors"] = ["<script>alert(1)</script>: boom"]
    run.save()
    health = check_health(Config.model_validate({"backup": {"storage": str(storage)}}), now=NOW)
    assert "<script>alert" not in render_html(health)

    old = os.umask(0o077)
    try:
        write_report(health, tmp_path / "www" / "index.html")
    finally:
        os.umask(old)
    for name in ("index.html", "status.json"):
        assert stat.S_IMODE((tmp_path / "www" / name).stat().st_mode) == 0o644
    assert stat.S_IMODE((tmp_path / "www").stat().st_mode) == 0o755


def test_manifests_are_private(tmp_path):
    write_json_atomic(tmp_path / "m.json", {})
    assert stat.S_IMODE((tmp_path / "m.json").stat().st_mode) == 0o600
