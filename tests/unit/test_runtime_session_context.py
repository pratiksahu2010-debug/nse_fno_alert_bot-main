import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from app.market_data.models import Candle
from app.runtime import LiveRuntime
from app.strategies.orb_gap import ORBGapStrategy


KEY = "NSE_EQ|TEST"


class FakeUpstox:
    def __init__(self, rows=None):
        self.rows = rows if rows is not None else [
            ["2026-12-08T03:45:00+00:00", 100, 101, 99, 100, 1000],
            ["2026-12-08T03:50:00+00:00", 100, 102, 99, 101, 1200],
            ["2026-12-08T03:55:00+00:00", 101, 103, 98, 102, 1500],
        ]

    async def intraday_candles(self, key, unit, interval):
        assert key == KEY
        assert unit == "minutes"
        assert interval == 5
        return {"data": {"candles": self.rows}}


def make_runtime():
    runtime = object.__new__(LiveRuntime)
    runtime.client = FakeUpstox()
    runtime.settings = SimpleNamespace(timezone="Asia/Kolkata", orb_range_minutes=15)
    runtime.hist = {}
    runtime.day_refs = {KEY: {"previous_close": 99.0}}
    runtime.open_ranges = {}
    runtime.session_context_blocked_keys = {KEY}
    runtime.strategy_diagnostics = {"ORB_GAP": {}, "MOMENTUM_EXPLOSION": {}}
    runtime.orb_done = set()
    runtime.orb = ORBGapStrategy(15, "11:30", 1.0, 85)
    return runtime


def test_cold_start_hydrates_today_open_and_opening_range():
    runtime = make_runtime()
    now = datetime(2026, 12, 8, 4, 0, tzinfo=timezone.utc)

    ready = asyncio.run(runtime._hydrate_current_session(KEY, now))

    assert ready is True
    assert KEY not in runtime.session_context_blocked_keys
    assert runtime.day_refs[KEY]["open"] == 100.0
    state = runtime.open_ranges[(KEY, now.date())]
    assert state == {"high": 103.0, "low": 98.0, "count": 3}


def test_orb_is_not_suppressed_by_missing_long_history_warmup():
    runtime = make_runtime()
    now = datetime(2026, 12, 8, 4, 0, tzinfo=timezone.utc)
    asyncio.run(runtime._hydrate_current_session(KEY, now))
    runtime.warmup_blocked_keys = {KEY}

    candle = SimpleNamespace(
        instrument_key=KEY,
        start=now,
        end=now + timedelta(minutes=5),
        open=102.0,
        high=106.0,
        low=102.0,
        close=106.0,
    )

    signal = runtime._evaluate_orb(candle, "TEST", candle.end, df=None)

    assert signal is None
    assert runtime.orb.evaluation_count == 1
    assert runtime.orb.last_rejection_reason == "QUALITY_SCORE_BELOW_MINIMUM"
    assert runtime.strategy_diagnostics["ORB_GAP"]["evaluated"] == 1


def test_partial_opening_range_prefix_is_seeded_for_live_continuation():
    first_bar = ["2026-12-08T03:45:00+00:00", 100, 101, 99, 100, 1000]
    runtime = make_runtime()
    runtime.client = FakeUpstox([first_bar])
    now = datetime(2026, 12, 8, 3, 50, tzinfo=timezone.utc)

    ready = asyncio.run(runtime._hydrate_current_session(KEY, now))

    assert ready is True
    assert runtime.open_ranges[(KEY, now.date())]["count"] == 1
    next_candle = SimpleNamespace(
        instrument_key=KEY,
        start=now,
        end=now + timedelta(minutes=5),
        open=100.0,
        high=102.0,
        low=99.0,
        close=101.0,
    )
    runtime._evaluate_orb(next_candle, "TEST", next_candle.end, df=None)
    assert runtime.open_ranges[(KEY, now.date())]["count"] == 2


def test_session_context_stays_blocked_when_official_open_is_missing():
    runtime = make_runtime()
    runtime.client = FakeUpstox([
        ["2026-12-08T03:50:00+00:00", 100, 102, 99, 101, 1200]
    ])
    now = datetime(2026, 12, 8, 3, 55, tzinfo=timezone.utc)

    ready = asyncio.run(runtime._hydrate_current_session(KEY, now))

    assert ready is False
    assert KEY in runtime.session_context_blocked_keys
    assert "open" not in runtime.day_refs[KEY]
