import pandas as pd

from app.strategies.momentum_explosion import MomentumExplosionStrategy, PARAMS


def test_momentum_explosion_defaults_match_the_specified_strategy():
    assert PARAMS["timeframe_minutes"] == 5
    assert PARAMS["entry_start"] == "09:45"
    assert PARAMS["entry_end"] == "14:45"
    assert PARAMS["rvol_period"] == 10
    assert PARAMS["adx_min"] == 22
    assert PARAMS["box_lookback"] == 6
    assert PARAMS["box_max_atr"] == 2.0
    assert PARAMS["tick_confirm_seconds"] == 3.0
    assert PARAMS["target_1_r"] == 1.5
    assert PARAMS["target_2_r"] == 2.5
    assert PARAMS["paper_mode"] is True
    assert PARAMS["place_orders"] is False


def test_strategy_fails_closed_without_100_completed_five_minute_bars():
    strategy = MomentumExplosionStrategy()
    index = pd.date_range("2026-12-01 03:45:00+00:00", periods=40, freq="5min")
    frame = pd.DataFrame({
        "open": 100.0, "high": 101.0, "low": 99.0,
        "close": 100.0, "volume": 1000.0,
    }, index=index)
    assert strategy.evaluate("NIFTY", frame) is None
    assert strategy.last_rejection_reason == "INSUFFICIENT_HISTORY_OR_COLUMNS"


def test_rvol_uses_ten_prior_sessions_of_the_same_time_slot():
    strategy = MomentumExplosionStrategy()
    index = pd.DatetimeIndex([
        pd.Timestamp("2026-11-01 09:45", tz="Asia/Kolkata") + pd.Timedelta(days=day)
        for day in range(11)
    ])
    frame = pd.DataFrame({
        "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.0,
        "volume": [100.0] * 10 + [200.0],
    }, index=index)
    assert strategy._relative_volume(frame).iloc[-1] == 2.0


def test_candle_quality_requires_directional_body_not_only_close_location():
    quality = MomentumExplosionStrategy._candle_quality
    assert quality("CALL", 100.0, 102.0, 99.0, 101.9)
    assert not quality("CALL", 102.0, 102.0, 99.0, 101.8)
    assert quality("PUT", 101.8, 102.0, 99.0, 99.2)
    assert not quality("PUT", 99.0, 102.0, 99.0, 99.2)
    assert not quality("CALL", 100.0, 100.0, 100.0, 100.0)


def test_tick_confirmation_continuity_uses_the_five_second_live_freshness_limit():
    strategy = MomentumExplosionStrategy()
    assert strategy.params["tick_confirm_seconds"] == 3.0
    assert strategy.params["tick_confirm_max_gap_seconds"] == 2.0


def test_post_exit_cooldown_blocks_only_the_same_symbol_direction():
    from datetime import datetime, timedelta, timezone
    strategy = MomentumExplosionStrategy()
    now = datetime(2026, 12, 10, 5, 0, tzinfo=timezone.utc)
    strategy.last_exit[("ABC", "CALL")] = now - timedelta(minutes=5)
    assert strategy.cooldown_active("ABC", "CALL", now) is True
    assert strategy.cooldown_active("ABC", "PUT", now) is False
    strategy.last_exit[("ABC", "PUT")] = now - timedelta(minutes=31)
    assert strategy.cooldown_active("ABC", "PUT", now) is False
