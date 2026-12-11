import asyncio
from types import SimpleNamespace

import app.alerts.delivery_worker as worker_module
from app.alerts.delivery_worker import DeliveryWorker


def test_telegram_worker_exits_without_touching_outbox_when_disabled(monkeypatch):
    calls = {"client": 0, "session": 0}

    def forbidden_client(*_args, **_kwargs):
        calls["client"] += 1
        raise AssertionError("Telegram client must not be constructed while delivery is disabled")

    def forbidden_session():
        calls["session"] += 1
        raise AssertionError("Outbox must not be inspected while delivery is disabled")

    monkeypatch.setattr(worker_module, "TelegramClient", forbidden_client)
    settings = SimpleNamespace(
        enable_telegram_delivery=False,
        telegram_bot_token="configured-token",
        telegram_chat_id="configured-chat",
    )

    asyncio.run(DeliveryWorker(forbidden_session, settings).run())

    assert calls == {"client": 0, "session": 0}
