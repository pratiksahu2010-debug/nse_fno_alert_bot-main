import asyncio
from types import SimpleNamespace

import pytest

import app.alerts.delivery_worker as worker_module
from app.alerts.delivery_worker import DeliveryWorker


class FakeContext:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class FakeSettings:
    # These tests exercise the delivery loop explicitly; production remains fail-closed.
    enable_telegram_delivery = True
    telegram_bot_token = "token"
    telegram_chat_id = "chat"


class FakeClient:
    def __init__(self, *_args):
        self.closed = False

    async def send(self, _body):
        return {"ok": True}

    async def close(self):
        self.closed = True


def test_claim_database_error_retries_without_terminating_worker(monkeypatch):
    calls = {"sessions": 0, "sleeps": []}

    def session_factory():
        calls["sessions"] += 1
        if calls["sessions"] == 1:
            raise RuntimeError("database unavailable")
        return FakeContext()

    class EmptyOutbox:
        def __init__(self, _session):
            pass

        def lease(self, _worker):
            return None

    async def controlled_sleep(delay):
        calls["sleeps"].append(delay)
        if len(calls["sleeps"]) == 2:
            raise asyncio.CancelledError

    monkeypatch.setattr(worker_module, "Outbox", EmptyOutbox)
    monkeypatch.setattr(worker_module, "TelegramClient", FakeClient)
    monkeypatch.setattr(worker_module.asyncio, "sleep", controlled_sleep)

    worker = DeliveryWorker(session_factory, FakeSettings())
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(worker.run())

    assert calls["sessions"] == 2
    assert calls["sleeps"] == [5, 1]


def test_success_audit_database_error_does_not_mark_delivery_failed(monkeypatch):
    calls = {"leases": 0, "success_audit": 0, "failure_audit": 0, "sleeps": 0}
    client_instances = []

    def session_factory():
        return FakeContext()

    class OneRowOutbox:
        def __init__(self, _session):
            pass

        def lease(self, _worker):
            calls["leases"] += 1
            if calls["leases"] == 1:
                return SimpleNamespace(
                    id=7, alert_id="alert-7", body="signal alert",
                    attempts=1, lease_owner="lease-7",
                )
            return None

    class SuccessfulSendClient(FakeClient):
        def __init__(self, *args):
            super().__init__(*args)
            client_instances.append(self)

    def fail_success_audit(*_args, **_kwargs):
        calls["success_audit"] += 1
        raise RuntimeError("audit database unavailable")

    def forbidden_failure_audit(*_args, **_kwargs):
        calls["failure_audit"] += 1
        raise AssertionError("a successful Telegram send is not a delivery failure")

    async def controlled_sleep(_delay):
        calls["sleeps"] += 1
        raise asyncio.CancelledError

    monkeypatch.setattr(worker_module, "Outbox", OneRowOutbox)
    monkeypatch.setattr(worker_module, "TelegramClient", SuccessfulSendClient)
    monkeypatch.setattr(worker_module, "record_delivery_success", fail_success_audit)
    monkeypatch.setattr(worker_module, "record_delivery_failure", forbidden_failure_audit)
    monkeypatch.setattr(worker_module.asyncio, "sleep", controlled_sleep)

    worker = DeliveryWorker(session_factory, FakeSettings())
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(worker.run())

    assert calls == {
        "leases": 2, "success_audit": 1, "failure_audit": 0, "sleeps": 1,
    }
    assert client_instances[0].closed is True


def test_failure_audit_database_error_returns_to_claim_loop(monkeypatch):
    calls = {"leases": 0, "failure_audit": 0, "sleeps": []}

    def session_factory():
        return FakeContext()

    class OneRowOutbox:
        def __init__(self, _session):
            pass

        def lease(self, _worker):
            calls["leases"] += 1
            if calls["leases"] == 1:
                return SimpleNamespace(
                    id=8, alert_id="alert-8", body="signal alert",
                    attempts=1, lease_owner="lease-8",
                )
            return None

    class FailedSendClient(FakeClient):
        async def send(self, _body):
            raise RuntimeError("telegram unavailable")

    def fail_failure_audit(*_args, **_kwargs):
        calls["failure_audit"] += 1
        raise RuntimeError("audit database unavailable")

    async def controlled_sleep(delay):
        calls["sleeps"].append(delay)
        if len(calls["sleeps"]) == 2:
            raise asyncio.CancelledError

    monkeypatch.setattr(worker_module, "Outbox", OneRowOutbox)
    monkeypatch.setattr(worker_module, "TelegramClient", FailedSendClient)
    monkeypatch.setattr(worker_module, "record_delivery_failure", fail_failure_audit)
    monkeypatch.setattr(worker_module.asyncio, "sleep", controlled_sleep)

    worker = DeliveryWorker(session_factory, FakeSettings())
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(worker.run())

    assert calls["failure_audit"] == 1
    assert calls["leases"] == 2
    assert calls["sleeps"][1] == 1


def test_lease_renewal_database_error_does_not_abandon_inflight_send(monkeypatch):
    calls = {"renewals": 0, "success_audit": 0, "leases": 0}
    send_started = asyncio.Event()
    release_send = asyncio.Event()

    def session_factory():
        return FakeContext()

    class OneRowOutbox:
        def __init__(self, _session):
            pass

        def lease(self, _worker):
            calls["leases"] += 1
            if calls["leases"] == 1:
                return SimpleNamespace(
                    id=9, alert_id="alert-9", body="signal alert",
                    attempts=1, lease_owner="lease-9",
                )
            return None

    class SlowSendClient(FakeClient):
        async def send(self, _body):
            send_started.set()
            await release_send.wait()
            return {"ok": True}

    worker = DeliveryWorker(session_factory, FakeSettings())

    def fail_renewal(_row_id, _lease_token):
        calls["renewals"] += 1
        raise RuntimeError("database unavailable")

    def success_audit(*_args, **_kwargs):
        calls["success_audit"] += 1
        return True

    async def controlled_wait(awaitables, timeout):
        await send_started.wait()
        # Return a timeout once to exercise lease renewal while send is in flight.
        if calls["renewals"] == 0:
            return set(), set(awaitables)
        release_send.set()
        return set(awaitables), set()

    async def controlled_sleep(_delay):
        raise asyncio.CancelledError

    monkeypatch.setattr(worker_module, "Outbox", OneRowOutbox)
    monkeypatch.setattr(worker_module, "TelegramClient", SlowSendClient)
    monkeypatch.setattr(worker_module, "record_delivery_success", success_audit)
    monkeypatch.setattr(worker_module.asyncio, "wait", controlled_wait)
    monkeypatch.setattr(worker_module.asyncio, "sleep", controlled_sleep)
    monkeypatch.setattr(worker, "_renew_lease", fail_renewal)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(worker.run())

    assert calls["renewals"] == 1
    assert calls["success_audit"] == 1
    assert calls["leases"] == 2
