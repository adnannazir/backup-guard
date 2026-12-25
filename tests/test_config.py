import pytest

from backup_guard.config import ConfigError, load_config

MINIMAL = """
backup:
  storage: /tmp/x
"""


def write(tmp_path, text):
    path = tmp_path / "backup-guard.yml"
    path.write_text(text)
    return path


def test_minimal_config_gets_defaults(tmp_path):
    cfg = load_config(write(tmp_path, MINIMAL))
    assert cfg.source.databases == "all"
    assert cfg.retention.daily == 7
    assert cfg.restore_test is None


def test_env_expansion(tmp_path, monkeypatch):
    monkeypatch.setenv("PGHOST_FOR_TEST", "db.internal")
    cfg = load_config(
        write(tmp_path, MINIMAL + "source:\n  host: ${PGHOST_FOR_TEST}\n  user: ${NOPE:-backup}\n")
    )
    assert cfg.source.host == "db.internal"
    assert cfg.source.user == "backup"


def test_missing_env_is_an_error(tmp_path):
    with pytest.raises(ConfigError, match="NOT_SET_ANYWHERE"):
        load_config(write(tmp_path, MINIMAL + "source:\n  host: ${NOT_SET_ANYWHERE}\n"))


def test_unknown_keys_are_rejected(tmp_path):
    with pytest.raises(ConfigError, match="pasword"):
        load_config(write(tmp_path, MINIMAL + "source:\n  pasword: oops\n"))


def test_bad_duration_rejected(tmp_path):
    text = MINIMAL + "restore_test:\n  target: host=x\n  every: sometimes\n"
    with pytest.raises(ConfigError, match="not a duration"):
        load_config(write(tmp_path, text))


def test_slack_needs_a_url(tmp_path):
    with pytest.raises(ConfigError, match="webhook_url or webhook_env"):
        load_config(write(tmp_path, MINIMAL + "alerts:\n  slack: {}\n"))


def test_missing_file(tmp_path):
    with pytest.raises(ConfigError, match="not found"):
        load_config(tmp_path / "nope.yml")
