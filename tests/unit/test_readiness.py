from types import SimpleNamespace

from app.readiness import readiness_snapshot


class FakeConnection:
    def exec_driver_sql(self, statement):
        assert statement == "SELECT 1"


class FakeEngine:
    def __init__(self, fails=False):
        self.fails = fails

    def connect(self):
        if self.fails:
            raise RuntimeError("database unavailable")
        return self

    def __enter__(self):
        return FakeConnection()

    def __exit__(self, exc_type, exc, tb):
        return False


class FakeUniverse:
    instruments = ["X"]
    version = "TEST"

    def __init__(self, valid=True):
        self.valid = valid

    def validate(self):
        if not self.valid:
            raise ValueError("incomplete F&O universe")
        return True


class FakeFeed:
    stale_seconds = 90
    signal_stale_seconds = 5
    stale_signal_ticks = 2
    received_ticks = 1

    def __init__(self, connected=True, fresh=True):
        self.connected = connected
        self.fresh = fresh

    def feed_fresh(self):
        return self.connected and self.fresh

    def tick_age_seconds(self):
        return 0.0 if self.fresh else 120.0


class FakeTask:
    def __init__(self, running=True):
        self.running = running

    def get_name(self):
        return "telegram-outbox"

    def done(self):
        return not self.running


class FakeRuntime:
    def __init__(self, connected=True, running=True, universe_valid=True,
                 feed_fresh=True, telegram_configured=True,
                 telegram_worker_running=True, telegram_delivery_enabled=True):
        self.running = running
        self.ws = FakeFeed(connected, feed_fresh)
        self.universe = FakeUniverse(universe_valid)
        self.settings = SimpleNamespace(
            telegram_bot_token="token" if telegram_configured else "",
            telegram_chat_id="chat" if telegram_configured else "",
            enable_telegram_delivery=telegram_delivery_enabled,
        )
        self.tasks = [FakeTask(telegram_worker_running)]


def test_readiness_passes_when_all_required_dependencies_are_ready():
    result = readiness_snapshot(FakeEngine(), FakeRuntime())

    assert result["ready"] is True
    assert result["not_ready_reasons"] == []
    assert result["checks"] == {
        "database": True,
        "runtime": True,
        "initialization_complete": True,
        "universe_valid": True,
        "feed_connected": True,
        "feed_fresh": True,
        "telegram_configured": True,
        "telegram_worker_running": True,
    }
    assert result["feed_tick_age_seconds"] == 0.0
    assert result["feed_signal_stale_seconds"] == 5
    assert result["feed_signal_tick_fresh"] is True
    assert result["feed_stale_signal_ticks"] == 2
    assert result["telegram_configured"] is True
    assert result["telegram_worker_running"] is True
    assert result["alert_only"] is True
    assert result["order_placement_enabled"] is False


def test_readiness_fails_when_feed_is_disconnected():
    result = readiness_snapshot(FakeEngine(), FakeRuntime(connected=False))

    assert result["ready"] is False
    assert "feed_connected" in result["not_ready_reasons"]
    assert "feed_fresh" in result["not_ready_reasons"]


def test_readiness_fails_when_connected_feed_is_stale():
    result = readiness_snapshot(FakeEngine(), FakeRuntime(feed_fresh=False))

    assert result["ready"] is False
    assert "feed_connected" not in result["not_ready_reasons"]
    assert "feed_fresh" in result["not_ready_reasons"]
    assert result["feed_tick_age_seconds"] == 120.0
    assert result["feed_signal_tick_fresh"] is False
    assert result["feed_stale_signal_ticks"] == 2


def test_readiness_fails_during_initialization_or_after_startup_error():
    initializing = readiness_snapshot(
        FakeEngine(), FakeRuntime(), initializing=True
    )
    failed = readiness_snapshot(
        FakeEngine(), None, startup_error="market data authorization failed"
    )

    assert initializing["ready"] is False
    assert "initialization_complete" in initializing["not_ready_reasons"]
    assert failed["ready"] is False
    assert "initialization_complete" in failed["not_ready_reasons"]
    assert failed["startup_error"] == "market data authorization failed"


def test_readiness_fails_when_database_or_universe_is_unavailable():
    no_database = readiness_snapshot(FakeEngine(fails=True), FakeRuntime())
    no_universe = readiness_snapshot(
        FakeEngine(), FakeRuntime(universe_valid=False)
    )

    assert no_database["ready"] is False
    assert "database" in no_database["not_ready_reasons"]
    assert no_universe["ready"] is False
    assert "universe_valid" in no_universe["not_ready_reasons"]
    assert no_universe["universe_error"] == "incomplete F&O universe"


def test_readiness_fails_when_runtime_is_not_running():
    result = readiness_snapshot(FakeEngine(), FakeRuntime(running=False))

    assert result["ready"] is False
    assert "runtime" in result["not_ready_reasons"]


def test_readiness_fails_when_telegram_credentials_are_missing():
    result = readiness_snapshot(
        FakeEngine(), FakeRuntime(telegram_configured=False)
    )

    assert result["ready"] is False
    assert "telegram_configured" in result["not_ready_reasons"]


def test_readiness_fails_when_telegram_outbox_worker_has_exited():
    result = readiness_snapshot(
        FakeEngine(), FakeRuntime(telegram_worker_running=False)
    )

    assert result["ready"] is False
    assert "telegram_worker_running" in result["not_ready_reasons"]



def test_readiness_passes_in_fail_closed_signal_only_mode_without_telegram():
    result = readiness_snapshot(
        FakeEngine(),
        FakeRuntime(
            telegram_configured=False,
            telegram_worker_running=False,
            telegram_delivery_enabled=False,
        ),
    )

    assert result["ready"] is True
    assert result["telegram_delivery_enabled"] is False
    assert result["telegram_configured"] is False
    assert result["telegram_worker_running"] is False
    assert "telegram_configured" not in result["not_ready_reasons"]
    assert "telegram_worker_running" not in result["not_ready_reasons"]


def test_readiness_still_requires_credentials_and_worker_when_delivery_enabled():
    no_credentials = readiness_snapshot(
        FakeEngine(),
        FakeRuntime(telegram_configured=False, telegram_delivery_enabled=True),
    )
    no_worker = readiness_snapshot(
        FakeEngine(),
        FakeRuntime(telegram_worker_running=False, telegram_delivery_enabled=True),
    )

    assert no_credentials["ready"] is False
    assert "telegram_configured" in no_credentials["not_ready_reasons"]
    assert no_worker["ready"] is False
    assert "telegram_worker_running" in no_worker["not_ready_reasons"]
