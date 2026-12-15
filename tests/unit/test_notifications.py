"""Unit tests untuk webhook notifications, fallback lokal, dan loader .env."""

import json
from unittest.mock import MagicMock, patch

import src.common.config as cfg
import src.common.notifications as notif


def test_load_local_env_populates_unset_vars_only(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "# comment\n"
        "DISCORD_WEBHOOK_URL=https://discord.example/webhook\n"
        'SLACK_WEBHOOK_URL="https://slack.example/hook"\n',
        encoding="utf-8",
    )
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://already-set.example/hook")
    monkeypatch.delenv("DISCORD_WEBHOOK_URL", raising=False)

    cfg.load_local_env(env_file)

    assert cfg.os.environ["DISCORD_WEBHOOK_URL"] == "https://discord.example/webhook"
    assert cfg.os.environ["SLACK_WEBHOOK_URL"] == "https://already-set.example/hook"


def test_send_alert_writes_local_jsonl_and_posts_when_configured(tmp_path, monkeypatch):
    log_path = tmp_path / "alert_history.jsonl"
    monkeypatch.setattr(notif, "METRICS_DIR", tmp_path)
    monkeypatch.setattr(notif, "ALERT_LOG_JSONL", log_path)
    monkeypatch.setattr(notif, "load_local_env", lambda: None)
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://discord.example/webhook")

    resp_ok = MagicMock(status_code=204)
    with patch("src.common.notifications.requests.post", return_value=resp_ok) as post:
        record = notif.send_alert("Test alert", severity="CRITICAL")

    assert post.call_count == 1
    assert record["delivery"] == {"slack": False, "discord": True}
    entries = [
        json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()
    ]
    assert len(entries) == 1
    assert entries[0]["severity"] == "CRITICAL"
