from types import SimpleNamespace

import httpx

from workers.telegram_alert import (
    format_alert_html,
    reset_local_cooldowns,
    send_telegram_alert,
)


class _CooldownRedis:
    def __init__(self):
        self.keys = set()

    def set(self, key, value, nx=False, ex=None):
        if nx and key in self.keys:
            return None
        self.keys.add(key)
        return True


def _settings(**overrides):
    base = {
        "telegram_bot_token": "123:ABC",
        "telegram_chat_id": "-100999",
        "telegram_alert_cooldown_seconds": 300,
        "bridge_host_label": "finhubkh-mt5-bridge (GCP)",
    }
    base.update(overrides)
    return SimpleNamespace(**base)


def test_telegram_alert_noop_when_unconfigured():
    reset_local_cooldowns()
    sent = send_telegram_alert(
        _settings(telegram_bot_token="", telegram_chat_id=""),
        key="k1",
        title="Test",
    )
    assert sent is False


def test_format_alert_escapes_html_and_truncates():
    msg = format_alert_html(
        title="Crash <script>&",
        details="x" * 4000,
        host_label="vm<1>",
        severity="critical",
    )
    assert "&lt;script&gt;&amp;" in msg
    assert "vm&lt;1&gt;" in msg
    assert "…(truncated)" in msg


def test_telegram_alert_sends_and_deduplicates_with_redis():
    reset_local_cooldowns()
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((str(request.url), request.content.decode("utf-8")))
        return httpx.Response(200, json={"ok": True})

    transport = httpx.MockTransport(handler)
    redis = _CooldownRedis()
    with httpx.Client(transport=transport) as http:
        first = send_telegram_alert(
            _settings(),
            key="worker:down",
            title="Workers offline",
            details="no heartbeat",
            redis_client=redis,
            http=http,
        )
        second = send_telegram_alert(
            _settings(),
            key="worker:down",
            title="Workers offline",
            details="no heartbeat",
            redis_client=redis,
            http=http,
        )

    assert first is True
    assert second is False
    assert len(calls) == 1
    assert "/bot123:ABC/sendMessage" in calls[0][0]
    assert "Workers offline" in calls[0][1]


def test_telegram_alert_local_cooldown_and_error_resilience():
    reset_local_cooldowns()
    calls = 0

    def failing_handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectTimeout("timeout")

    with httpx.Client(transport=httpx.MockTransport(failing_handler)) as http:
        first = send_telegram_alert(
            _settings(),
            key="redis:down",
            title="Redis down",
            details="refused",
            redis_client=None,
            http=http,
        )
        # Cooldown prevents immediate retry storm even on failure
        second = send_telegram_alert(
            _settings(),
            key="redis:down",
            title="Redis down",
            details="refused",
            redis_client=None,
            http=http,
        )

    assert first is False
    assert second is False
    assert calls == 1
