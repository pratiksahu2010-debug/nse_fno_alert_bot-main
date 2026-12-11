from datetime import datetime, timezone

import pandas as pd

from app.strategies.momentum_explosion import MomentumExplosionStrategy
from app.strategies.orb_gap import ORBGapStrategy
from app.market_data.models import Candle


def test_momentum_reports_insufficient_history_instead_of_silent_none():
    strategy = MomentumExplosionStrategy()
    index = pd.date_range("2026-12-08 03:45", periods=8, freq="5min", tz="UTC")
    frame = pd.DataFrame(
        {
            "open": [100.0] * 8,
            "high": [101.0] * 8,
            "low": [99.0] * 8,
            "close": [100.5] * 8,
            "volume": [1000.0] * 8,
        },
        index=index,
    )

    assert strategy.evaluate("TEST", frame, gap_pct=0.5) is None
    assert strategy.last_rejection_reason == "INSUFFICIENT_HISTORY_OR_COLUMNS"
    assert strategy.rejection_counts["INSUFFICIENT_HISTORY_OR_COLUMNS"] == 1


def test_orb_reports_missing_opening_range():
    strategy = ORBGapStrategy()
    candle = Candle(
        instrument_key="NSE_EQ|TEST",
        start=datetime(2026, 12, 8, 4, 0, tzinfo=timezone.utc),
        end=datetime(2026, 12, 8, 4, 5, tzinfo=timezone.utc),
        open=100.0,
        high=102.0,
        low=99.0,
        close=101.5,
        volume=1000.0,
    )

    assert strategy.evaluate(
        "TEST", 100.0, 99.0, None, None, candle,
        datetime(2026, 12, 8, 4, 5, tzinfo=timezone.utc),
    ) is None
    assert strategy.last_rejection_reason == "OPENING_RANGE_UNAVAILABLE"
    assert strategy.rejection_counts["OPENING_RANGE_UNAVAILABLE"] == 1


def test_runtime_diagnostics_track_hybrid_and_arbiter_rejections_per_candle():
    from app.runtime import LiveRuntime
    runtime = object.__new__(LiveRuntime)
    runtime._diagnostic_window_end = None
    runtime.strategy_diagnostics = {}
    first = datetime(2026, 12, 10, 4, 0, tzinfo=timezone.utc)
    second = first + pd.Timedelta(minutes=5).to_pytimedelta()
    runtime._begin_strategy_diagnostic_window(first)
    runtime._record_strategy_result("HYBRID_CALL_PUT", None, "ADX_BELOW_MINIMUM")
    runtime._record_strategy_result("ARBITER", None, "ACTIVE_TRADE_FOR_SYMBOL")
    assert runtime.strategy_diagnostics["HYBRID_CALL_PUT"]["rejections"]["ADX_BELOW_MINIMUM"] == 1
    assert runtime.strategy_diagnostics["ARBITER"]["rejections"]["ACTIVE_TRADE_FOR_SYMBOL"] == 1
    runtime._begin_strategy_diagnostic_window(second)
    assert "HYBRID_CALL_PUT" in runtime.strategy_diagnostics
    assert "ARBITER" in runtime.strategy_diagnostics
    assert runtime.strategy_diagnostics["HYBRID_CALL_PUT"] == {}
    assert runtime.strategy_diagnostics["ARBITER"] == {}
