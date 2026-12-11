import pandas as pd
import pytest

from app.backtesting.hybrid import simulate_hybrid_trade
from app.signals.models import Signal
from app.strategies.hybrid_call_put import HybridConfig


@pytest.mark.parametrize("side,tier,outcome,high,low,expected_gross_r", [
    ("PUT", "A", "TP", 100.5, 96.5, 2.0),
    ("PUT", "A", "SL", 102.0, 98.0, -1.0),
    ("PUT", "B", "TP", 100.5, 96.5, 2.0),
    ("PUT", "B", "SL", 102.0, 98.0, -1.0),
    ("CALL", "A", "TP", 103.5, 99.5, 2.0),
    ("CALL", "A", "SL", 102.0, 98.0, -1.0),
    ("CALL", "A", "SL", 104.0, 98.0, -1.0),  # both touched: SL wins
])
def test_hybrid_exit_fixtures(side, tier, outcome, high, low, expected_gross_r):
    idx = pd.date_range("2026-11-02 10:00", periods=2, freq="5min", tz="Asia/Kolkata")
    entry = 100.0
    stop = 101.5 if side == "PUT" else 98.5
    target = 97.0 if side == "PUT" else 103.0
    signal = Signal.create("FIXTURE", "HYBRID_CALL_PUT", side, "TIER_A", idx[0] + pd.Timedelta(minutes=5), entry, {
        "tier": tier, "atr": 1.0, "sl": stop, "target": target,
        "ema9": 99.0 if side == "PUT" else 101.0, "ema21": 100.0,
        "vwap": 100.2 if side == "PUT" else 99.8, "rsi": 42.0 if side == "PUT" else 58.0,
        "adx": 35.0, "plus_di": 10.0 if side == "PUT" else 30.0,
        "minus_di": 30.0 if side == "PUT" else 10.0, "rvol": 1.2,
        "ema_gap_pct": 0.01, "atr_pct": 0.2, "vwap_dist_pct": 0.1,
    })
    frame = pd.DataFrame([
        {"open": 100.0, "high": 100.2, "low": 99.8, "close": 100.0, "volume": 1000},
        {"open": 100.0, "high": high, "low": low, "close": 100.0, "volume": 1000},
    ], index=idx)
    result = simulate_hybrid_trade(frame, signal, 0, HybridConfig())
    assert result["outcome"] == outcome
    assert result["gross_r"] == pytest.approx(expected_gross_r)
    assert result["cost_r"] == pytest.approx(100.0 * 0.0004 / 1.5)
    assert result["net_r"] == pytest.approx(expected_gross_r - 100.0 * 0.0004 / 1.5)


def test_hybrid_time_exit_uses_1515_close():
    idx = pd.date_range("2026-11-02 15:05", periods=2, freq="5min", tz="Asia/Kolkata")
    signal = Signal.create("FIXTURE", "HYBRID_CALL_PUT", "PUT", "TIER_B", idx[0] + pd.Timedelta(minutes=5), 100.0, {
        "tier": "B", "atr": 1.0, "sl": 101.5, "target": 97.0,
        "ema9": 99.0, "ema21": 100.0, "vwap": 100.2, "rsi": 42.0,
        "adx": 35.0, "plus_di": 10.0, "minus_di": 30.0, "rvol": 0.8,
        "ema_gap_pct": 0.01, "atr_pct": 0.2, "vwap_dist_pct": 0.4,
    })
    frame = pd.DataFrame([
        {"open": 100.0, "high": 100.2, "low": 99.8, "close": 100.0, "volume": 1000},
        {"open": 100.0, "high": 100.5, "low": 99.5, "close": 99.7, "volume": 1000},
    ], index=idx)
    result = simulate_hybrid_trade(frame, signal, 0, HybridConfig())
    assert result["outcome"] == "TIME"
    assert result["exit"] == pytest.approx(99.7)
