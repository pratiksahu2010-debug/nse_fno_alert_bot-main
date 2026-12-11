import pandas as pd
import pytest

from app.backtesting.engine import BacktestEngine
from app.signals.models import Signal


class RecordingMomentum:
    params = {"timezone": "Asia/Kolkata", "ema_fast": 9}
    last_signal = {}
    daily_counts = {}
    pending_breakouts = {}

    def __init__(self):
        self.seen = []
        self.marked = []

    def evaluate(self, symbol, frame, index_df=None, gap_pct=None):
        self.seen.append((
            frame.index[-1],
            index_df.index[-1] if index_df is not None and len(index_df) else None,
            gap_pct,
        ))
        return None

    def mark_persisted(self, signal):
        self.marked.append(signal.signal_id)


def _session(day, open_price, close_price):
    index = pd.date_range(
        f"{day} 09:15", periods=75, freq="5min", tz="Asia/Kolkata"
    ).tz_convert("UTC")
    frame = pd.DataFrame({
        "open": [open_price] + [close_price] * 74,
        "high": [max(open_price, close_price) + 0.2] * 75,
        "low": [min(open_price, close_price) - 0.2] * 75,
        "close": [close_price] * 75,
        "volume": [1000.0] * 75,
    }, index=index)
    return frame


def test_momentum_backtest_supplies_completed_nifty_prefix_and_live_opening_gap():
    stock = pd.concat([
        _session("2026-12-01", 100.0, 100.0),
        _session("2026-12-02", 101.0, 101.0),
    ])
    nifty = stock.copy()
    momentum = RecordingMomentum()
    result = BacktestEngine(momentum=momentum).run_momentum(
        stock, "RELIANCE", index_df=nifty
    )
    assert result.empty
    second_day_open = _session("2026-12-02", 101.0, 101.0).index[0]
    observation = next(item for item in momentum.seen if item[0] == second_day_open)
    assert observation[1] == second_day_open
    assert observation[2] == pytest.approx(1.0)


def test_non_nifty_momentum_backtest_requires_nifty_confirmation_data():
    frame = _session("2026-12-01", 100.0, 100.0)
    with pytest.raises(ValueError, match="--index-input is required"):
        BacktestEngine(momentum=RecordingMomentum()).run_momentum(frame, "RELIANCE")


def test_momentum_backtest_uses_live_stop_targets_and_ema9_exit():
    index = pd.date_range(
        "2026-12-01 03:45:00+00:00", periods=43, freq="5min"
    )
    closes = [100.0] * 41 + [98.0, 97.0]
    frame = pd.DataFrame({
        "open": [100.0] * 43,
        "high": [101.0] * 41 + [99.0, 98.0],
        "low": [99.0] * 41 + [97.0, 96.0],
        "close": closes,
        "volume": [1000.0] * 43,
    }, index=index)
    signal = Signal.create(
        "RELIANCE",
        "MOMENTUM_EXPLOSION",
        "CALL",
        "SQUEEZE_DONCHIAN_BREAKOUT",
        index[40].to_pydatetime() + pd.Timedelta(minutes=5),
        100.0,
        {
            "atr": 1.0,
            "stop_loss": 95.0,
            "structure_low": 90.0,
            "structure_high": 101.0,
            "target_1_r": 1.5,
            "target_2_r": 2.5,
            "weak_momentum_bars": 2,
            "exit_if_rvol_below": 1.0,
        },
    )
    trade = BacktestEngine()._simulate(frame, 40, signal, "RELIANCE")
    assert trade is not None
    assert trade["sl"] == pytest.approx(95.0)
    assert trade["tp1"] == pytest.approx(107.5)
    assert trade["tp2"] == pytest.approx(112.5)
    assert trade["reason"] == "EMA9_CLOSE_EXIT"
    assert trade["exit"] == pytest.approx(98.0)
    assert trade["exit_timestamp"] == index[41]


def test_wait_for_pullback_signal_is_not_counted_as_an_open_backtest_trade():
    stock = pd.concat([
        _session("2026-12-01", 100.0, 100.0),
        _session("2026-12-02", 101.0, 101.0),
    ])
    nifty = stock.copy()

    class WaitSignalMomentum(RecordingMomentum):
        def evaluate(self, symbol, frame, index_df=None, gap_pct=None):
            super().evaluate(symbol, frame, index_df, gap_pct)
            if len(self.seen) != 1:
                return None
            return Signal.create(
                symbol, "MOMENTUM_EXPLOSION", "CALL", "WAIT_FOR_PULLBACK",
                frame.index[-1].to_pydatetime() + pd.Timedelta(minutes=5),
                float(frame.close.iloc[-1]),
                {"wait_for_pullback": True, "entry_type": "WAIT_FOR_PULLBACK",
                 "breakout_level": 100.0},
            )

    momentum = WaitSignalMomentum()
    result = BacktestEngine(momentum=momentum).run_momentum(
        stock, "RELIANCE", index_df=nifty
    )
    assert result.empty
    assert len(momentum.marked) == 1
