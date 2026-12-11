from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from app.market_data.models import Candle
from app.runtime import LiveRuntime


def test_reconnect_restores_exact_open_and_opening_range_from_history():
    start = datetime(2026, 11, 27, 3, 45, tzinfo=timezone.utc)  # 09:15 IST
    bars = [
        Candle("X", start + timedelta(minutes=5 * i),
               start + timedelta(minutes=5 * (i + 1)),
               100 + i, 105 + i, 98 + i, 103 + i, 1000, "historical")
        for i in range(3)
    ]
    runtime = object.__new__(LiveRuntime)
    runtime.settings = SimpleNamespace(timezone="Asia/Kolkata", orb_range_minutes=15)
    runtime.hist = {"X": bars}
    runtime.day_refs = {"X": {"previous_close": 95.0}}
    runtime.open_ranges = {}

    runtime._restore_opening_range_from_history(
        "X", datetime(2026, 11, 27, 4, 0, tzinfo=timezone.utc)
    )

    assert runtime.day_refs["X"] == {"previous_close": 95.0, "open": 100.0}
    assert runtime.open_ranges[("X", datetime(2026, 11, 27).date())] == {
        "high": 107.0,
        "low": 98.0,
        "count": 3,
    }


def test_live_first_five_minute_bar_sets_open_from_candle_not_tick():
    start = datetime(2026, 11, 27, 3, 45, tzinfo=timezone.utc)
    candle = Candle(
        "X", start, start + timedelta(minutes=5),
        100.0, 104.0, 99.0, 103.0, 500.0, "live"
    )
    runtime = object.__new__(LiveRuntime)
    runtime.settings = SimpleNamespace(timezone="Asia/Kolkata")
    runtime.day_refs = {}

    runtime._remember_session_open(candle)

    assert runtime.day_refs["X"]["open"] == 100.0


@pytest.mark.asyncio
async def test_live_runtime_dispatches_only_registered_engines():
    start = datetime(2026, 11, 27, 3, 45, tzinfo=timezone.utc)
    candle = Candle(
        "X", start, start + timedelta(minutes=5),
        100.0, 104.0, 99.0, 103.0, 500.0, "live"
    )
    runtime = object.__new__(LiveRuntime)
    runtime.settings = SimpleNamespace(timezone="Asia/Kolkata")
    runtime.hist = {}
    runtime.universe = SimpleNamespace(instruments=[{"instrument_key": "X", "symbol": "ABC"}])
    runtime.momentum = SimpleNamespace(evaluate=Mock(return_value=None), last_rejection_reason=None)
    runtime.engine_manager = Mock()
    runtime.engine_manager.is_enabled.return_value = False
    runtime.engine_manager.on_candle_close.return_value = []
    runtime._manage_trades = AsyncMock()
    runtime._remember_session_open = Mock()
    runtime._evaluate_orb = Mock(return_value=None)

    await runtime._on_five(candle)

    runtime.engine_manager.on_candle_close.assert_called_once()
    runtime._evaluate_orb.assert_not_called()
    runtime.momentum.evaluate.assert_not_called()
