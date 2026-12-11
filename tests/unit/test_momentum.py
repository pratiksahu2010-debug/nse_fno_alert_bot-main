from datetime import datetime, timedelta
from types import SimpleNamespace

import pandas as pd

from app.signals.models import Signal
from app.strategies.momentum_explosion import MomentumExplosionStrategy, PARAMS


def make_frame(periods=40):
    index = pd.date_range("2026-11-30 18:40:00+00:00", periods=periods, freq="5min")
    return pd.DataFrame({
        "open": 100.0, "high": 101.0, "low": 99.0,
        "close": 100.0, "volume": 1000.0,
    }, index=index)


def test_requires_long_bollinger_percentile_warmup():
    strategy = MomentumExplosionStrategy()
    assert strategy.evaluate("ABC", make_frame()) is None
    assert strategy.last_rejection_reason == "INSUFFICIENT_HISTORY_OR_COLUMNS"


def test_rvol_uses_ten_prior_sessions_at_the_same_five_minute_slot():
    strategy = MomentumExplosionStrategy()
    index = pd.DatetimeIndex([
        pd.Timestamp("2026-11-01 09:45", tz="Asia/Kolkata") + pd.Timedelta(days=day)
        for day in range(11)
    ])
    frame = pd.DataFrame({
        "open": [100.0] * 11, "high": [101.0] * 11,
        "low": [99.0] * 11, "close": [100.0] * 11,
        "volume": [100.0] * 10 + [200.0],
    }, index=index)
    result = strategy._relative_volume(frame)
    assert result.iloc[-1] == 2.0


def test_tick_confirmation_requires_three_continuous_valid_seconds():
    strategy = MomentumExplosionStrategy()
    stamp = datetime(2026, 12, 10, 4, 15, tzinfo=__import__("datetime").timezone.utc)
    candidate = Signal.create("ABC", "MOMENTUM_EXPLOSION", "CALL",
        "MOMENTUM_EXPLOSION_BREAKOUT", stamp, 100.0, {
            "atr": 2.0, "vwap": 99.0, "box_high": 100.0, "box_low": 98.0,
            "candle_open": 99.5, "previous_day_high": 110.0, "previous_day_low": 90.0,
        })
    strategy.arm_tick_confirmation(candidate, "NSE_EQ|ABC")
    def tick(seconds, price=100.8):
        return SimpleNamespace(
            instrument_key="NSE_EQ|ABC",
            timestamp=stamp + timedelta(seconds=seconds),
            price=price,
        )
    assert strategy.confirm_tick(tick(1)) is None
    assert strategy.confirm_tick(tick(2)) is None
    confirmed = strategy.confirm_tick(tick(4))
    assert confirmed is not None
    assert confirmed.direction == "CALL"
    assert confirmed.entry == 100.8
    assert confirmed.metadata["tick_confirmed"] is True
    assert confirmed.metadata["tick_confirmation_duration_seconds"] == 3.0
    assert confirmed.metadata["stop_loss"] == 98.8
    assert confirmed.metadata["target_1"] == 103.8


def test_invalid_tick_resets_continuous_confirmation_timer():
    strategy = MomentumExplosionStrategy()
    stamp = datetime(2026, 12, 10, 4, 15, tzinfo=__import__("datetime").timezone.utc)
    candidate = Signal.create("ABC", "MOMENTUM_EXPLOSION", "CALL",
        "MOMENTUM_EXPLOSION_BREAKOUT", stamp, 100.0, {
            "atr": 2.0, "vwap": 99.0, "box_high": 100.0, "box_low": 98.0,
            "candle_open": 99.5, "previous_day_high": 110.0, "previous_day_low": 90.0,
        })
    strategy.arm_tick_confirmation(candidate, "NSE_EQ|ABC")
    def tick(seconds, price):
        return SimpleNamespace(instrument_key="NSE_EQ|ABC",
                               timestamp=stamp + timedelta(seconds=seconds), price=price)
    assert strategy.confirm_tick(tick(1, 100.8)) is None
    assert strategy.confirm_tick(tick(2, 99.9)) is None
    assert strategy.confirm_tick(tick(4, 100.8)) is None
    assert strategy.confirm_tick(tick(7, 100.8)) is None
    assert strategy.confirm_tick(tick(8, 100.8)) is None
    assert strategy.confirm_tick(tick(10, 100.8)) is not None


def test_strategy_is_signal_only_and_uses_specified_core_thresholds():
    strategy = MomentumExplosionStrategy()
    assert strategy.params["place_orders"] is False
    assert strategy.params["paper_mode"] is True
    assert strategy.params["adx_min"] == 22
    assert strategy.params["box_lookback"] == 6
    assert strategy.params["tick_confirm_seconds"] == 3
    assert PARAMS["bb_period"] == 20
    assert PARAMS["bb_std"] == 2.0
    assert PARAMS["bb_squeeze_percentile"] == 20.0
