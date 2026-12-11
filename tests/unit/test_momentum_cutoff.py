import pandas as pd

from app.strategies.momentum_explosion import MomentumExplosionStrategy


def frame_ending_at(end):
    index = pd.date_range(end=pd.Timestamp(end), periods=125, freq="5min")
    return pd.DataFrame({
        "open": 100.0, "high": 101.0, "low": 99.0,
        "close": 100.0, "volume": 1000.0,
    }, index=index)


def test_candle_closing_before_0930_is_rejected():
    # Last bar starts 09:20 IST and closes 09:25 IST.
    df = frame_ending_at("2026-12-01 09:20:00+05:30")
    assert MomentumExplosionStrategy().evaluate("ABC", df, index_df=df, gap_pct=0) is None


def test_candle_closing_after_1430_is_rejected():
    # Last bar starts 14:30 IST and closes 14:35 IST.
    df = frame_ending_at("2026-12-01 14:30:00+05:30")
    assert MomentumExplosionStrategy().evaluate("ABC", df, index_df=df, gap_pct=0) is None
