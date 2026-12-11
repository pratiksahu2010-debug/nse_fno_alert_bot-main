import asyncio
from types import SimpleNamespace

import pytest

from app.market_data.websocket_manager import WebsocketManager


async def noop(_):
    return None


class FakeSocket:
    def __init__(self, events, manager):
        self.events = events
        self.manager = manager
    async def send(self, payload):
        self.events.append("subscribe")
    def __aiter__(self):
        return self
    async def __anext__(self):
        self.manager.stop()
        raise StopAsyncIteration


class FakeConnect:
    def __init__(self, socket):
        self.socket = socket
    async def __aenter__(self):
        return self.socket
    async def __aexit__(self, *args):
        return False


@pytest.mark.asyncio
async def test_initial_connection_skips_expensive_repair_callback(monkeypatch):
    events = []
    async def repair():
        events.append("repair")
    manager = WebsocketManager(
        client=None, keys=["NSE_EQ|X"],
        decoder=lambda _: {"packet_type": "market_info", "ticks": [], "market_status": {}},
        on_tick=noop, before_connect=repair,
    )
    async def authorize():
        events.append("authorize")
        return {"data": {"authorized_redirect_uri": "wss://example.invalid"}}
    manager.client = SimpleNamespace(authorize_market_feed=authorize)
    socket = FakeSocket(events, manager)
    monkeypatch.setattr(
        "app.market_data.websocket_manager.websockets.connect",
        lambda *a, **k: FakeConnect(socket),
    )
    await manager.run()
    assert events[:2] == ["authorize", "subscribe"]
    assert "repair" not in events
    assert manager.connection_attempts == 1
    assert manager.connected is False


@pytest.mark.asyncio
async def test_reconnect_callback_runs_before_second_authorization(monkeypatch):
    events = []
    async def repair():
        events.append("repair")
    manager = WebsocketManager(
        client=None, keys=["NSE_EQ|X"],
        decoder=lambda _: {"packet_type": "market_info", "ticks": [], "market_status": {}},
        on_tick=noop, before_connect=repair,
    )
    attempts = {"count": 0}
    async def authorize():
        attempts["count"] += 1
        events.append("authorize")
        return {"data": {"authorized_redirect_uri": "wss://example.invalid"}}
    manager.client = SimpleNamespace(authorize_market_feed=authorize)

    class DisconnectThenStopSocket(FakeSocket):
        async def __anext__(self):
            if attempts["count"] == 1:
                raise RuntimeError("simulated transport disconnect")
            await asyncio.sleep(0)  # allow the post-subscription repair task to start
            self.manager.stop()
            raise StopAsyncIteration

    def connect(*args, **kwargs):
        return FakeConnect(DisconnectThenStopSocket(events, manager))

    real_sleep = asyncio.sleep

    async def no_wait(_):
        await real_sleep(0)

    monkeypatch.setattr("app.market_data.websocket_manager.websockets.connect", connect)
    monkeypatch.setattr("app.market_data.websocket_manager.asyncio.sleep", no_wait)
    await manager.run()
    assert events[:5] == ["authorize", "subscribe", "authorize", "subscribe", "repair"]
    assert manager.connection_attempts == 2


def test_initial_snapshot_does_not_count_as_live_market_data():
    manager = WebsocketManager(None, ["X"], lambda payload: payload, noop)
    manager.connected = True
    manager.subscribed_at = 100.0
    manager.market_status = {"NSE_EQ": "NORMAL_OPEN"}
    tick = SimpleNamespace(instrument_key="X")
    asyncio.run(manager._handle_payload({
        "packet_type": "initial_feed", "ticks": [tick], "market_status": {},
    }))
    assert manager.received_initial_packets == 1
    assert manager.received_ticks == 1
    assert manager.received_live_ticks == 0
    assert manager.last_live_tick_at is None
    assert manager.feed_fresh() is False


def test_live_packet_and_tick_make_active_market_feed_fresh():
    manager = WebsocketManager(None, ["X"], lambda payload: payload, noop)
    manager.connected = True
    manager.subscribed_at = 100.0
    manager.market_status = {"NSE_EQ": "NORMAL_OPEN"}
    tick = SimpleNamespace(instrument_key="X")
    asyncio.run(manager._handle_payload({
        "packet_type": "live_feed", "ticks": [tick], "market_status": {},
    }))
    assert manager.received_live_packets == 1
    assert manager.received_live_ticks == 1
    assert manager.feed_fresh()


def test_market_info_and_initial_snapshot_are_sufficient_when_all_segments_closed():
    manager = WebsocketManager(None, ["X"], lambda payload: payload, noop)
    manager.connected = True
    manager.subscribed_at = 100.0
    asyncio.run(manager._handle_payload({
        "packet_type": "market_info", "ticks": [],
        "market_status": {"NSE_EQ": "NORMAL_CLOSE", "NSE_FO": "NORMAL_CLOSE"},
    }))
    tick = SimpleNamespace(instrument_key="X")
    asyncio.run(manager._handle_payload({
        "packet_type": "initial_feed", "ticks": [tick], "market_status": {},
    }))
    assert manager.market_closed is True
    assert manager.feed_fresh() is True
    assert manager.stale_keys() == []


def test_disconnect_invalidates_feed_freshness():
    manager = WebsocketManager(None, ["X"], lambda payload: payload, noop)
    manager.connected = True
    manager.subscribed_at = 100.0
    manager.market_status = {"NSE_EQ": "NORMAL_OPEN"}
    tick = SimpleNamespace(instrument_key="X")
    asyncio.run(manager._handle_payload({
        "packet_type": "live_feed", "ticks": [tick], "market_status": {},
    }))
    manager.connected = False
    assert manager.feed_fresh() is False


def test_unknown_market_state_does_not_claim_closed_market_readiness():
    manager = WebsocketManager(None, ["X"], lambda payload: payload, noop)
    manager.connected = True
    manager.subscribed_at = 100.0
    manager.market_status = {"NSE_EQ": "UNKNOWN_99"}
    assert manager.market_closed is False
    assert manager.feed_fresh() is False



def test_nse_closed_is_ready_when_unrelated_upstox_segments_remain_open():
    manager = WebsocketManager(
        None,
        ["NSE_EQ|RELIANCE", "NSE_INDEX|Nifty 50"],
        lambda payload: payload,
        noop,
    )
    manager.connected = True
    manager.subscribed_at = 100.0
    asyncio.run(manager._handle_payload({
        "packet_type": "market_info",
        "ticks": [],
        "market_status": {
            "NSE_EQ": "CLOSING_START",
            "NSE_INDEX": "CLOSING_END",
            "NSE_FO": "NORMAL_CLOSE",
            "MCX_FO": "NORMAL_OPEN",
            "BSE_FO": "NORMAL_OPEN",
        },
        "cas_market_status": {
            "NSE_EQ": {"status": "CAS_STOP"},
            "NSE_INDEX": {"status": "CAS_STOP"},
        },
    }))
    assert manager.market_closed is True
    assert manager.market_active is False
    assert manager.eligible_keys() == []
    assert manager.feed_fresh() is True
    assert manager.last_initial_snapshot_at is None
    assert manager.stale_keys() == []


def test_subscribed_open_segment_stays_active_when_unrelated_segment_is_closed():
    manager = WebsocketManager(
        None,
        ["NSE_EQ|RELIANCE"],
        lambda payload: payload,
        noop,
    )
    manager.connected = True
    manager.subscribed_at = 100.0
    asyncio.run(manager._handle_payload({
        "packet_type": "market_info",
        "ticks": [],
        "market_status": {
            "NSE_EQ": "NORMAL_OPEN",
            "MCX_FO": "NORMAL_CLOSE",
        },
    }))
    tick = SimpleNamespace(instrument_key="NSE_EQ|RELIANCE")
    asyncio.run(manager._handle_payload({
        "packet_type": "live_feed", "ticks": [tick], "market_status": {},
    }))
    assert manager.market_closed is False
    assert manager.market_active is True
    assert manager.feed_fresh() is True


def test_index_segment_uses_explicit_nse_equity_market_status_fallback():
    manager = WebsocketManager(
        None,
        ["NSE_EQ|RELIANCE", "NSE_INDEX|Nifty 50"],
        lambda payload: payload,
        noop,
    )
    manager.connected = True
    manager.subscribed_at = 100.0
    asyncio.run(manager._handle_payload({
        "packet_type": "market_info",
        "ticks": [],
        "market_status": {
            "NSE_EQ": "NORMAL_CLOSE",
            "MCX_FO": "NORMAL_OPEN",
        },
    }))
    assert manager.market_closed is True
    assert manager.market_active is False
    assert manager.feed_fresh() is True
    assert manager.unclassified_keys() == []



def test_closing_start_is_non_trading_for_subscribed_nse_segments():
    manager = WebsocketManager(
        None,
        ["NSE_EQ|RELIANCE", "NSE_INDEX|Nifty 50"],
        lambda payload: payload,
        noop,
    )
    manager.connected = True
    manager.subscribed_at = 100.0
    asyncio.run(manager._handle_payload({
        "packet_type": "market_info",
        "ticks": [],
        "market_status": {
            "NSE_EQ": "CLOSING_START",
            "NSE_INDEX": "CLOSING_START",
            "NSE_FO": "NORMAL_CLOSE",
            "MCX_FO": "NORMAL_OPEN",
        },
    }))
    assert manager.market_closed is True
    assert manager.market_active is False
    assert manager.eligible_keys() == []
    assert manager.feed_fresh() is True
    assert manager.last_initial_snapshot_at is None



def test_stale_exchange_timestamp_does_not_refresh_live_feed_or_reach_strategy():
    from datetime import datetime, timedelta, timezone

    seen = []

    async def collect(tick):
        seen.append(tick)

    manager = WebsocketManager(
        None, ["NSE_EQ|X"], lambda payload: payload, collect,
        stale_seconds=90,
    )
    manager.connected = True
    manager.subscribed_at = 100.0
    manager.market_status = {"NSE_EQ": "NORMAL_OPEN"}
    stale_tick = SimpleNamespace(
        instrument_key="NSE_EQ|X",
        timestamp=datetime.now(timezone.utc) - timedelta(minutes=3),
    )

    asyncio.run(manager._handle_payload({
        "packet_type": "live_feed", "ticks": [stale_tick], "market_status": {},
    }))

    assert seen == []
    assert manager.stale_event_ticks == 1
    assert manager.received_live_packets == 1
    assert manager.received_live_ticks == 0
    assert manager.last_live_tick_at is None
    assert manager.feed_fresh() is False


@pytest.mark.asyncio
async def test_live_ticks_are_drained_but_blocked_during_reconnect_repair():
    seen = []

    async def collect(tick):
        seen.append(tick)

    manager = WebsocketManager(
        None, ["NSE_EQ|X"], lambda payload: payload, collect,
    )
    manager.connected = True
    manager.subscribed_at = 100.0
    manager.market_status = {"NSE_EQ": "NORMAL_OPEN"}
    manager.repairing = True
    tick = SimpleNamespace(instrument_key="NSE_EQ|X")

    await manager._handle_payload({
        "packet_type": "live_feed", "ticks": [tick], "market_status": {},
    })

    assert seen == []
    assert manager.repair_blocked_ticks == 1
    assert manager.received_live_packets == 1
    assert manager.received_live_ticks == 0
    assert manager.feed_fresh() is False


def test_feed_readiness_stays_false_until_reconnect_repair_finishes():
    manager = WebsocketManager(None, ["NSE_EQ|X"], lambda payload: payload, noop)
    manager.connected = True
    manager.subscribed_at = 100.0
    manager.market_status = {"NSE_EQ": "NORMAL_OPEN"}
    manager.repairing = True
    tick = SimpleNamespace(instrument_key="NSE_EQ|X")
    asyncio.run(manager._handle_payload({
        "packet_type": "live_feed", "ticks": [tick], "market_status": {},
    }))
    manager.repairing = False
    manager.last_live_packet_at = None
    manager.last_live_tick_at = None
    assert manager.feed_fresh() is False


@pytest.mark.asyncio
async def test_initial_snapshot_seeds_callback_but_never_reaches_strategy():
    seeded = []
    delivered = []
    async def seed(tick):
        seeded.append(tick)
    async def collect(tick):
        delivered.append(tick)
    manager = WebsocketManager(
        None, ["NSE_EQ|X"], lambda payload: payload, collect,
        on_snapshot=seed,
    )
    manager.market_status = {"NSE_EQ": "NORMAL_OPEN"}
    tick = SimpleNamespace(instrument_key="NSE_EQ|X", cumulative_volume=1000)
    await manager._handle_payload({
        "packet_type": "initial_feed", "ticks": [tick], "market_status": {},
    })
    assert seeded == [tick]
    assert delivered == []


@pytest.mark.asyncio
async def test_tick_older_than_five_seconds_is_not_sent_to_strategy():
    from datetime import datetime, timedelta, timezone
    seen = []
    async def collect(tick):
        seen.append(tick)
    manager = WebsocketManager(
        None, ["NSE_EQ|X"], lambda payload: payload, collect,
        stale_seconds=90, signal_stale_seconds=5,
    )
    manager.connected = True
    manager.subscribed_at = 100.0
    manager.market_status = {"NSE_EQ":"NORMAL_OPEN"}
    stale_tick = SimpleNamespace(
        instrument_key="NSE_EQ|X",
        timestamp=datetime.now(timezone.utc)-timedelta(seconds=6),
    )
    await manager._handle_payload({
        "packet_type":"live_feed","ticks":[stale_tick],"market_status":{},
    })
    assert seen == []
    assert manager.stale_signal_ticks == 1
    assert manager.received_live_ticks == 0



def test_handshake_error_detail_extracts_safe_broker_fields_and_redacts_secrets():
    response = SimpleNamespace(
        body=b'{"error":"access_denied","message":"Bearer abc123 access_token=secret wss://feed.example/path?code=one-time","code":"CONNECTION_LIMIT"}',
    )
    detail = WebsocketManager._safe_handshake_detail(response)
    assert "error=access_denied" in detail
    assert "CONNECTION_LIMIT" in detail
    assert "Bearer [redacted]" in detail
    assert "access_token=[redacted]" in detail
    assert "[redacted-url]" in detail
    assert "abc123" not in detail
    assert "secret" not in detail
    assert "one-time" not in detail


def test_handshake_error_detail_does_not_log_unstructured_response_body():
    response = SimpleNamespace(body=b"Authorization: Bearer private-token")
    assert WebsocketManager._safe_handshake_detail(response) == "non-JSON rejection body"


@pytest.mark.asyncio
async def test_new_credentials_close_old_socket_and_wake_reconnect_wait():
    manager = WebsocketManager(None, ["NSE_EQ|X"], lambda payload: payload, noop)

    class ClosableSocket:
        def __init__(self):
            self.closed = False
        async def close(self, code=None, reason=None):
            self.closed = True

    socket = ClosableSocket()
    manager._active_socket = socket
    await manager.credentials_updated()
    assert socket.closed is True
    assert manager._retry_event.is_set() is True

    # A fresh token must bypass a pending retry delay.
    await asyncio.wait_for(manager._wait_before_retry(30), timeout=0.1)
    assert manager._retry_event.is_set() is False
