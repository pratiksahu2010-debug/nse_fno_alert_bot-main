from datetime import datetime, timedelta, timezone

from app.market_data.models import Candle
from app.runtime import LiveRuntime


def candle(start, close=100.0):
    return Candle(
        instrument_key="NSE_EQ|TEST",
        start=start,
        end=start + timedelta(minutes=5),
        open=close,
        high=close + 1,
        low=close - 1,
        close=close,
        volume=1000.0,
        source="live",
    )


def test_startup_hydrated_latest_candle_is_evaluated_once():
    start = datetime(2026, 12, 8, 4, 0, tzinfo=timezone.utc)
    hydrated = candle(start, 100.0)
    live = candle(start, 101.0)

    runtime = LiveRuntime.__new__(LiveRuntime)
    runtime.hist = {hydrated.instrument_key: [hydrated]}
    runtime.hydrated_unprocessed_five = {hydrated.instrument_key: start}

    assert runtime._accept_live_five_candle(live) is True
    assert runtime.hist[hydrated.instrument_key][-1] is live
    assert runtime._accept_live_five_candle(live) is False


def test_newer_live_candle_appends_and_older_repair_candle_is_ignored():
    start = datetime(2026, 12, 8, 4, 0, tzinfo=timezone.utc)
    first = candle(start)
    runtime = LiveRuntime.__new__(LiveRuntime)
    runtime.hist = {first.instrument_key: [first]}
    runtime.hydrated_unprocessed_five = {}

    newer = candle(start + timedelta(minutes=5), 102.0)
    older = candle(start - timedelta(minutes=5), 99.0)

    assert runtime._accept_live_five_candle(newer) is True
    assert runtime._accept_live_five_candle(older) is False
    assert [row.start for row in runtime.hist[first.instrument_key]] == [
        start, start + timedelta(minutes=5)
    ]
