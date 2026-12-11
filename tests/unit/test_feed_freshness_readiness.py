from types import SimpleNamespace

from app.readiness import readiness_snapshot


class FakeConnection:
    def exec_driver_sql(self, query):
        assert query == "SELECT 1"


class FakeEngine:
    def connect(self):
        return FakeContext()


class FakeContext:
    def __enter__(self):
        return FakeConnection()

    def __exit__(self, *args):
        return False


class FakeUniverse:
    instruments = [{"instrument_key": "X"}]
    version = "test"

    def validate(self):
        return True


class FakeTask:
    def get_name(self):
        return "telegram-outbox"

    def done(self):
        return False


def runtime_with_feed(fresh):
    ws = SimpleNamespace(
        connected=True,
        stale_seconds=90,
        received_ticks=3,
        feed_fresh=lambda: fresh,
        tick_age_seconds=lambda: 2.0 if fresh else 120.0,
        packet_age_seconds=lambda: 2.0 if fresh else 120.0,
        market_status={"NSE_EQ": "NORMAL_OPEN"},
        market_closed=False,
        market_active=True,
        last_market_info_at=1.0,
        last_initial_snapshot_at=1.0,
        received_live_packets=1,
        received_live_ticks=3,
        received_initial_packets=1,
        received_market_info_packets=1,
        reconnect_count=0,
    )
    settings = SimpleNamespace(
        telegram_bot_token="test-token",
        telegram_chat_id="test-chat",
    )
    return SimpleNamespace(
        universe=FakeUniverse(),
        ws=ws,
        running=True,
        settings=settings,
        tasks=[FakeTask()],
    )


def test_readiness_requires_recent_feed_tick_not_just_connected_socket():
    snapshot = readiness_snapshot(FakeEngine(), runtime_with_feed(False))
    assert snapshot["checks"]["feed_connected"] is True
    assert snapshot["checks"]["feed_fresh"] is False
    assert snapshot["ready"] is False
    assert "feed_fresh" in snapshot["not_ready_reasons"]


def test_readiness_accepts_connected_socket_with_recent_feed_tick():
    snapshot = readiness_snapshot(FakeEngine(), runtime_with_feed(True))
    assert snapshot["ready"] is True
    assert snapshot["checks"]["feed_fresh"] is True
    assert snapshot["feed_tick_age_seconds"] == 2.0


def test_readiness_fails_if_socket_is_disconnected_even_if_tick_was_recent():
    runtime = runtime_with_feed(True)
    runtime.ws.connected = False
    snapshot = readiness_snapshot(FakeEngine(), runtime)
    assert snapshot["ready"] is False
    assert snapshot["checks"]["feed_fresh"] is False



def test_readiness_does_not_require_every_eligible_symbol_to_tick():
    runtime = runtime_with_feed(True)
    runtime.ws.keys = [f"NSE_FO|SYMBOL{i}" for i in range(220)]
    runtime.ws.eligible_keys = lambda: runtime.ws.keys
    runtime.ws.stale_keys = lambda: runtime.ws.keys[1:]
    runtime.ws.unclassified_keys = lambda: []

    snapshot = readiness_snapshot(FakeEngine(), runtime)

    assert snapshot["ready"] is True
    assert snapshot["checks"]["instrument_market_classified"] is True
    assert snapshot["instrument_freshness"] is False
    assert snapshot["feed_fresh_instruments"] == 1
    assert snapshot["feed_stale_instruments"] == 219


def test_readiness_still_fails_when_market_segment_is_unclassified():
    runtime = runtime_with_feed(True)
    runtime.ws.keys = ["NSE_FO|SYMBOL0"]
    runtime.ws.eligible_keys = lambda: runtime.ws.keys
    runtime.ws.stale_keys = lambda: []
    runtime.ws.unclassified_keys = lambda: ["NSE_FO|SYMBOL0"]

    snapshot = readiness_snapshot(FakeEngine(), runtime)

    assert snapshot["ready"] is False
    assert "instrument_market_classified" in snapshot["not_ready_reasons"]
