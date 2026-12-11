import numpy as np
import pandas as pd
import pytest

from app.strategies.hybrid_call_put import HybridCallPutStrategy, HybridConfig, hybrid_indicators


def _bars():
    idx = pd.date_range("2026-11-02 09:15", periods=80, freq="5min", tz="Asia/Kolkata")
    close = pd.Series(np.linspace(100, 104, len(idx)), index=idx)
    return pd.DataFrame({
        "open": close - 0.1, "high": close + 0.3, "low": close - 0.3,
        "close": close, "volume": np.arange(len(idx), dtype=float) + 1000,
    }, index=idx)


def test_ema_matches_pandas_reference():
    frame = _bars()
    got = hybrid_indicators(frame)
    expected9 = frame.close.ewm(span=9, adjust=False, min_periods=9).mean()
    expected21 = frame.close.ewm(span=21, adjust=False, min_periods=21).mean()
    pd.testing.assert_series_equal(got.ema9, expected9, check_names=False)
    pd.testing.assert_series_equal(got.ema21, expected21, check_names=False)


def test_vwap_matches_grouped_typical_price_reference_and_resets_daily():
    frame = _bars()
    frame.index = frame.index.where(frame.index < frame.index[40], frame.index + pd.Timedelta(days=1))
    frame = frame.sort_index()
    got = hybrid_indicators(frame)
    dates = pd.Series(frame.index.date, index=frame.index)
    tp = (frame.high + frame.low + frame.close) / 3
    vol = frame.volume
    expected = (tp * vol).groupby(dates).cumsum() / vol.groupby(dates).cumsum()
    pd.testing.assert_series_equal(got.vwap, expected, check_names=False)


def test_rsi_atr_and_adx_use_wilder_smoothing_reference():
    frame = _bars()
    got = hybrid_indicators(frame)
    dates = pd.Series(frame.index.date, index=frame.index)
    first = dates.ne(dates.shift(1))
    change = frame.close.diff().mask(first, 0.0)
    gain, loss = change.clip(lower=0), (-change).clip(lower=0)
    ag = gain.ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    al = loss.ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    expected_rsi = 100 - 100 / (1 + ag / al.replace(0, np.nan))
    expected_rsi = expected_rsi.mask((al == 0) & (ag > 0), 100)
    pd.testing.assert_series_equal(got.rsi, expected_rsi, check_names=False)

    prev = frame.close.shift(1)
    tr = pd.concat([(frame.high-frame.low).abs(), (frame.high-prev).abs(), (frame.low-prev).abs()], axis=1).max(axis=1).mask(first, frame.high-frame.low)
    expected_atr = tr.ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    pd.testing.assert_series_equal(got.atr, expected_atr, check_names=False)

    up, down = frame.high.diff(), -frame.low.diff()
    plus = up.where((up > down) & (up > 0), 0).mask(first, 0)
    minus = down.where((down > up) & (down > 0), 0).mask(first, 0)
    pdi = 100 * plus.ewm(alpha=1/14, adjust=False, min_periods=14).mean() / expected_atr
    mdi = 100 * minus.ewm(alpha=1/14, adjust=False, min_periods=14).mean() / expected_atr
    dx = 100 * (pdi-mdi).abs() / (pdi+mdi).replace(0, np.nan)
    expected_adx = dx.ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    pd.testing.assert_series_equal(got.plus_di, pdi, check_names=False)
    pd.testing.assert_series_equal(got.minus_di, mdi, check_names=False)
    pd.testing.assert_series_equal(got.adx, expected_adx, check_names=False)


def test_rvol_excludes_current_bar_and_uses_previous_20_bars():
    frame = _bars()
    got = hybrid_indicators(frame)
    expected = frame.volume / frame.volume.shift(1).rolling(20, min_periods=20).mean()
    pd.testing.assert_series_equal(got.rvol, expected, check_names=False)


@pytest.mark.parametrize("direction,tier,outcome", [
    ("PUT", "A", "WIN"), ("PUT", "A", "LOSS"),
    ("PUT", "B", "WIN"), ("PUT", "B", "LOSS"),
    ("CALL", "A", "WIN"), ("CALL", "A", "LOSS"),
])
def test_six_worked_signal_fixtures_assert_every_indicator(monkeypatch, direction, tier, outcome):
    # Explicit deterministic indicator snapshot exercises the shared decision gates.
    from app.strategies import hybrid_call_put as module
    index = pd.date_range("2026-11-02 09:15", periods=40, freq="5min", tz="Asia/Kolkata")
    close = 100.0
    call = direction == "CALL"
    vals = {
        "ema9": 100.001 if call else 99.999, "ema21": 100.0,
        "vwap": 99.9 if call else 100.1, "rsi": 58.0 if call else 42.0,
        "atr": 0.2, "plus_di": 30.0 if call else 10.0,
        "minus_di": 10.0 if call else 30.0, "adx": 35.0,
        "rvol": 1.2 if (call or tier == "A") else 0.8,
        "ema_gap_pct": 0.001, "atr_pct": 0.2, "vwap_dist_pct": 0.1 if (call or tier == "A") else 0.4,
        "close": close,
    }
    # Previous EMA pair is on the opposite side to create a fresh crossover.
    prev = {"ema9": 100.0, "ema21": 100.001} if call else {"ema9": 100.001, "ema21": 100.0}
    idx = pd.date_range("2026-11-02 09:15", periods=40, freq="5min", tz="Asia/Kolkata")
    stamps = pd.Series(idx + pd.Timedelta(minutes=5), index=idx)
    row = pd.DataFrame([vals], index=[idx[-1]])
    row["bar_end"] = stamps.iloc[-1]
    row["local_bar_end"] = stamps.iloc[-1]
    previous = pd.DataFrame([prev], index=[idx[-2]])
    for key in vals:
        if key not in {"ema9", "ema21"}:
            previous[key] = vals[key]
    combined = pd.concat([previous, row]).reindex(idx[-2:])
    monkeypatch.setattr(module, "hybrid_indicators", lambda *_a, **_k: combined)
    strategy = HybridCallPutStrategy(HybridConfig())
    signal = strategy.evaluate("FIXTURE", _bars().iloc[:40])
    assert signal is not None
    assert signal.direction == direction
    assert signal.metadata["tier"] == tier
    for key in ("ema9", "ema21", "vwap", "rsi", "atr", "plus_di", "minus_di",
                "adx", "rvol", "ema_gap_pct", "atr_pct", "vwap_dist_pct"):
        assert signal.metadata[key] == pytest.approx(vals[key])
    assert signal.metadata["sl"] == pytest.approx(100.0 - 0.3 if call else 100.0 + 0.3)
    assert signal.metadata["target"] == pytest.approx(100.0 + 0.6 if call else 100.0 - 0.6)


def test_hybrid_rejection_diagnostics_report_insufficient_history():
    strategy = HybridCallPutStrategy(HybridConfig())
    assert strategy.evaluate("FIXTURE", _bars().iloc[:10]) is None
    assert strategy.last_rejection_reason == "INSUFFICIENT_HISTORY"
    assert strategy.rejection_counts["INSUFFICIENT_HISTORY"] == 1


def test_hybrid_cooldown_is_same_symbol_and_direction_and_starts_after_persistence():
    from datetime import timedelta
    from app.signals.models import Signal
    strategy = HybridCallPutStrategy(HybridConfig(cooldown_minutes=30))
    stamp = pd.Timestamp("2026-12-10 05:00:00", tz="UTC").to_pydatetime()
    signal = Signal.create("RELIANCE", "HYBRID_CALL_PUT", "CALL", "TIER_A", stamp, 100.0, {})
    assert strategy.cooldown_active("RELIANCE", "CALL", stamp + timedelta(minutes=1)) is False
    strategy.mark_persisted(signal)
    assert strategy.cooldown_active("RELIANCE", "CALL", stamp + timedelta(minutes=29)) is True
    assert strategy.cooldown_active("RELIANCE", "PUT", stamp + timedelta(minutes=1)) is False
    assert strategy.cooldown_active("TCS", "CALL", stamp + timedelta(minutes=1)) is False
    assert strategy.cooldown_active("RELIANCE", "CALL", stamp + timedelta(minutes=31)) is False

    # The post-exit cooldown must begin at exit, not at the original entry signal.
    exit_at = stamp + timedelta(minutes=20)
    strategy.mark_closed(signal, exit_at)
    assert strategy.cooldown_active("RELIANCE", "CALL", exit_at + timedelta(minutes=29)) is True
    assert strategy.cooldown_active("RELIANCE", "CALL", exit_at + timedelta(minutes=30)) is False
