import json
from datetime import datetime, timedelta, timezone
from unittest import mock

from backup_guard.alerts import Event, notify
from backup_guard.config import AlertsConfig, Config
from backup_guard.report import render_html, render_text
from backup_guard.status import check_health, restore_test_due

from .conftest import make_run

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)


def config(storage, **extra):
    data = {"backup": {"storage": str(storage)}}
    data.update(extra)
    return Config.model_validate(data)


def logical(cfg):
    return check_health(cfg, now=NOW).kinds["logical"]


def test_healthy_with_recent_backup(storage):
    make_run(storage, NOW - timedelta(hours=3))
    health = check_health(config(storage), now=NOW)
    assert health.ok, health.problems


def test_stale_backup_is_a_problem(storage):
    make_run(storage, NOW - timedelta(hours=30))
    health = check_health(config(storage), now=NOW)
    assert not health.ok
    assert "old" in health.problems[0]


def test_no_backup_is_a_problem(storage):
    health = check_health(config(storage), now=NOW)
    assert health.problems == ["no good backup exists"]


def test_failed_newest_run_is_reported(storage):
    make_run(storage, NOW - timedelta(hours=5))
    make_run(storage, NOW - timedelta(hours=1), status="failed", verify_ok=None)
    health = check_health(config(storage), now=NOW)
    assert any("not good" in p and "boom" in p for p in health.problems)


def test_failed_restore_test_is_reported(storage):
    run = make_run(storage, NOW - timedelta(hours=2))
    run.data["restore_test"] = {
        "run_id": run.run_id,
        "ok": False,
        "finished_at": (NOW - timedelta(hours=1)).isoformat(),
        "duration_s": 4,
        "databases": [],
    }
    run.save()
    cfg = config(storage, restore_test={"target": "host=scratch"})
    health = check_health(cfg, now=NOW)
    assert any("restore test" in p and "failed" in p for p in health.problems)
    assert "FAILED" in render_html(health)
    assert "PROBLEMS FOUND" in render_text(health)


def test_restore_test_due(storage):
    run = make_run(storage, NOW - timedelta(hours=2))
    cfg = config(storage, restore_test={"target": "host=scratch", "every": "1d"})
    assert restore_test_due(cfg, logical(cfg), NOW)
    run.data["restore_test"] = {"run_id": run.run_id, "ok": True, "finished_at": NOW.isoformat()}
    run.save()
    assert not restore_test_due(cfg, logical(cfg), NOW + timedelta(hours=5))
    assert restore_test_due(cfg, logical(cfg), NOW + timedelta(days=1))
    run.data["restore_test"]["ok"] = False
    run.save()
    assert restore_test_due(cfg, logical(cfg), NOW + timedelta(minutes=1))


def test_success_is_quiet_unless_asked():
    cfg = AlertsConfig(webhook={"url": "http://hooks.invalid/x"})
    with mock.patch("backup_guard.alerts.send_webhook") as send:
        notify(cfg, Event("backup", True, "fine"))
        send.assert_not_called()
        notify(cfg, Event("backup", False, "broken"))
        send.assert_called_once()


def test_ping_on_success_and_failure():
    cfg = AlertsConfig(ping={"url": "https://hc.invalid/abc"})
    with mock.patch("backup_guard.alerts.send_ping") as ping:
        notify(cfg, Event("backup", True, "fine"))
        notify(cfg, Event("backup", False, "broken"))
        assert ping.call_count == 2


def test_channel_errors_are_returned_not_raised():
    cfg = AlertsConfig(webhook={"url": "http://127.0.0.1:9/never"})
    errors = notify(cfg, Event("backup", False, "broken"))
    assert errors and errors[0].startswith("webhook:")


def test_webhook_payload_is_json():
    cfg = AlertsConfig(webhook={"url": "http://hooks.invalid/x"}, label="shop-prod")
    with mock.patch("backup_guard.alerts.webhook.post_json") as post:
        notify(cfg, Event("verify", False, "verification failed", ["shop.dump: checksum"]))
    payload = post.call_args.args[1]
    json.dumps(payload)
    assert payload["subject"] == "[shop-prod] backup-guard FAILED: verification failed"
    assert payload["details"] == ["shop.dump: checksum"]


def test_slack_message_format():
    cfg = AlertsConfig(slack={"webhook_url": "https://hooks.slack.invalid/x"})
    with mock.patch("backup_guard.alerts.slack.post_json") as post:
        notify(cfg, Event("backup", False, "backup failed", ["shop: connection refused"]))
    text = post.call_args.args[1]["text"]
    assert text.startswith(":rotating_light:")
    assert "shop: connection refused" in text


def test_email_message():
    from backup_guard.alerts.email import build_message
    from backup_guard.config import EmailConfig

    cfg = EmailConfig(smtp_host="localhost", to=["ops@example.com", "dba@example.com"])
    msg = build_message(cfg, Event("backup", False, "backup failed", ["disk full"]))
    assert msg["To"] == "ops@example.com, dba@example.com"
    assert "disk full" in msg.get_content()
