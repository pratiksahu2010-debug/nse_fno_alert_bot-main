import pandas as pd

from app.strategies.signal_suite import SignalSuite


def trending_frame(periods=80, freq="5min"):
    index = pd.date_range("2026-11-02 03:45:00+00:00", periods=periods, freq=freq)
    close = pd.Series([100 + i * 0.2 for i in range(periods)], index=index)
    return pd.DataFrame({
        "open": close - 0.05,
        "high": close + 0.10,
        "low": close - 0.10,
        "close": close,
        "volume": 1000.0,
    }, index=index)


def test_suite_exposes_all_seven_requested_modules():
    assert set(SignalSuite.MODULES) == {
        "BIG_MOMENTUM",
        "VOLUME_BREAKOUT",
        "BREAKOUT_RETEST",
        "TREND_CONTINUATION",
        "PULLBACK_RECOVERY",
        "VWAP_RECLAIM",
        "MTF_TREND_ALIGNMENT",
    }


def test_suite_fails_closed_without_timezone_aware_completed_bars():
    suite = SignalSuite()
    frame = trending_frame()
    frame.index = frame.index.tz_localize(None)
    assert suite.evaluate("RELIANCE", frame, frame) == []


def test_suite_requires_recent_one_minute_confirmation():
    suite = SignalSuite(adx_min=10, rvol_min=0.1)
    five = trending_frame()
    # A 5m setup without a completed 1m confirmation must never emit a signal.
    assert suite.evaluate("RELIANCE", five, None) == []
    assert suite.evaluate("RELIANCE", five, pd.DataFrame()) == []


def test_one_minute_confirmation_must_match_direction_and_be_recent():
    suite = SignalSuite()
    end = pd.Timestamp("2026-11-02 10:00:00+05:30").to_pydatetime()
    index = pd.DatetimeIndex([
        pd.Timestamp("2026-11-02 04:28:00+00:00"),
        pd.Timestamp("2026-11-02 04:29:00+00:00"),
    ])
    bullish = pd.DataFrame({
        "open": [100.0, 100.0], "high": [101.0, 102.0],
        "low": [99.0, 99.5], "close": [100.5, 101.5],
    }, index=index)
    assert suite._one_minute_confirmed(bullish, "CALL", end) is True
    assert suite._one_minute_confirmed(bullish, "PUT", end) is False


def test_future_one_minute_bar_cannot_confirm_earlier_five_minute_candle():
    suite = SignalSuite()
    end = pd.Timestamp("2026-11-02 10:00:00+05:30").to_pydatetime()
    index = pd.DatetimeIndex([
        pd.Timestamp("2026-11-02 04:30:00+00:00"),
        pd.Timestamp("2026-11-02 04:31:00+00:00"),
    ])
    future = pd.DataFrame({
        "open": [100.0, 100.0], "high": [101.0, 102.0],
        "low": [99.0, 99.5], "close": [100.5, 101.5],
    }, index=index)
    assert suite._one_minute_confirmed(future, "CALL", end) is False



def test_emitted_candidates_include_structural_stops_for_live_and_backtest(monkeypatch):
    import app.strategies.signal_suite as suite_module
    from app.risk.stop_loss import structural_stop

    index = pd.date_range("2026-11-02 03:45:00+00:00", periods=30, freq="5min")
    frame = pd.DataFrame({
        "open": [100.0] * 29 + [104.0],
        "high": [101.0] * 29 + [106.0],
        "low": [99.0] * 29 + [103.0],
        "close": [100.0] * 29 + [105.0],
        "volume": [1000.0] * 30,
    }, index=index)

    def indicator(value):
        return lambda series, *args, **kwargs: pd.Series(value, index=series.index, dtype=float)

    monkeypatch.setattr(suite_module, "ema", lambda series, period: pd.Series(
        102.0 if period == 9 else 100.0, index=series.index
    ))
    monkeypatch.setattr(suite_module, "atr", indicator(1.0))
    monkeypatch.setattr(suite_module, "adx", indicator(30.0))
    monkeypatch.setattr(suite_module, "rsi", indicator(60.0))
    monkeypatch.setattr(suite_module, "session_vwap", indicator(100.0))
    monkeypatch.setattr(suite_module, "relative_volume", indicator(2.0))
    monkeypatch.setattr(suite_module, "macd_histogram", indicator(1.0))
    monkeypatch.setattr(
        suite_module, "completed_15m_bars",
        lambda *args, **kwargs: pd.DataFrame(columns=["open", "high", "low", "close", "volume"]),
    )

    candle_end = index[-1].to_pydatetime() + pd.Timedelta(minutes=5)
    one_index = pd.DatetimeIndex([candle_end - pd.Timedelta(minutes=2), candle_end - pd.Timedelta(minutes=1)])
    one = pd.DataFrame({
        "open": [103.0, 104.0], "high": [104.5, 105.5],
        "low": [102.5, 103.5], "close": [104.0, 105.0],
    }, index=one_index)

    candidates = SignalSuite(adx_min=18, rvol_min=1.5).evaluate("RELIANCE", frame, one)
    assert candidates
    for candidate in candidates:
        assert candidate.metadata["structure_low"] < candidate.entry
        assert candidate.metadata["structure_high"] > candidate.entry
        assert structural_stop(candidate, candidate.metadata["atr"]) is not None



def test_bearish_candidates_include_valid_put_structural_stop(monkeypatch):
    import app.strategies.signal_suite as suite_module
    from app.risk.stop_loss import structural_stop

    index = pd.date_range("2026-11-02 03:45:00+00:00", periods=30, freq="5min")
    frame = pd.DataFrame({
        "open": [100.0] * 29 + [100.0],
        "high": [101.0] * 29 + [100.5],
        "low": [99.0] * 29 + [98.0],
        "close": [100.0] * 29 + [98.5],
        "volume": [1000.0] * 30,
    }, index=index)

    def indicator(value):
        return lambda series, *args, **kwargs: pd.Series(value, index=series.index, dtype=float)

    monkeypatch.setattr(suite_module, "ema", lambda series, period: pd.Series(
        99.0 if period == 9 else 100.0, index=series.index
    ))
    monkeypatch.setattr(suite_module, "atr", indicator(1.0))
    monkeypatch.setattr(suite_module, "adx", indicator(30.0))
    monkeypatch.setattr(suite_module, "rsi", indicator(40.0))
    monkeypatch.setattr(suite_module, "session_vwap", indicator(100.0))
    monkeypatch.setattr(suite_module, "relative_volume", indicator(2.0))
    monkeypatch.setattr(suite_module, "macd_histogram", indicator(-1.0))
    monkeypatch.setattr(
        suite_module, "completed_15m_bars",
        lambda *args, **kwargs: pd.DataFrame(columns=["open", "high", "low", "close", "volume"]),
    )

    candle_end = index[-1].to_pydatetime() + pd.Timedelta(minutes=5)
    one_index = pd.DatetimeIndex([candle_end - pd.Timedelta(minutes=2), candle_end - pd.Timedelta(minutes=1)])
    one = pd.DataFrame({
        "open": [99.8, 99.4], "high": [100.0, 99.6],
        "low": [99.3, 98.9], "close": [99.5, 99.0],
    }, index=one_index)

    candidates = SignalSuite(adx_min=18, rvol_min=1.5).evaluate("RELIANCE", frame, one)
    puts = [candidate for candidate in candidates if candidate.direction == "PUT"]
    assert puts
    for candidate in puts:
        assert candidate.metadata["structure_high"] > candidate.entry
        assert structural_stop(candidate, candidate.metadata["atr"]) is not None


def test_breakout_retest_module_emits_on_retest_of_prior_range_boundary(monkeypatch):
    import app.strategies.signal_suite as suite_module

    index = pd.date_range("2026-11-02 03:45:00+00:00", periods=30, freq="5min")
    frame = pd.DataFrame({
        "open": [100.0] * 28 + [101.5, 102.0],
        "high": [101.0] * 28 + [103.0, 103.0],
        "low": [99.0] * 28 + [101.5, 100.9],
        "close": [100.0] * 28 + [102.0, 102.5],
        "volume": [1000.0] * 30,
    }, index=index)

    def indicator(value):
        return lambda series, *args, **kwargs: pd.Series(value, index=series.index, dtype=float)

    monkeypatch.setattr(suite_module, "ema", lambda series, period: pd.Series(
        102.0 if period == 9 else 100.0, index=series.index
    ))
    monkeypatch.setattr(suite_module, "atr", indicator(1.0))
    monkeypatch.setattr(suite_module, "adx", indicator(30.0))
    monkeypatch.setattr(suite_module, "rsi", indicator(60.0))
    monkeypatch.setattr(suite_module, "session_vwap", indicator(100.0))
    monkeypatch.setattr(suite_module, "relative_volume", indicator(2.0))
    monkeypatch.setattr(suite_module, "macd_histogram", indicator(1.0))
    monkeypatch.setattr(
        suite_module, "completed_15m_bars",
        lambda *args, **kwargs: pd.DataFrame(columns=["open", "high", "low", "close", "volume"]),
    )

    candle_end = index[-1].to_pydatetime() + pd.Timedelta(minutes=5)
    one_index = pd.DatetimeIndex([candle_end - pd.Timedelta(minutes=2), candle_end - pd.Timedelta(minutes=1)])
    one = pd.DataFrame({
        "open": [102.0, 102.1], "high": [102.3, 102.8],
        "low": [101.8, 102.0], "close": [102.1, 102.6],
    }, index=one_index)
    candidates = SignalSuite(adx_min=18, rvol_min=1.5).evaluate("RELIANCE", frame, one)
    assert any(candidate.module == "BREAKOUT_RETEST" for candidate in candidates)


def test_mtf_strategy_requires_and_emits_with_completed_15m_trend(monkeypatch):
    import app.strategies.signal_suite as suite_module

    index = pd.date_range("2026-11-02 00:00:00+00:00", periods=90, freq="5min")
    close = pd.Series([100.0] * 89 + [105.0], index=index)
    frame = pd.DataFrame({
        "open": close - 0.1, "high": close + 0.1,
        "low": close - 0.2, "close": close, "volume": 1000.0,
    }, index=index)

    def indicator(value):
        return lambda series, *args, **kwargs: pd.Series(value, index=series.index, dtype=float)

    monkeypatch.setattr(suite_module, "ema", lambda series, period: pd.Series(
        102.0 if period == 9 else 100.0, index=series.index
    ))
    monkeypatch.setattr(suite_module, "atr", indicator(1.0))
    monkeypatch.setattr(suite_module, "adx", indicator(30.0))
    monkeypatch.setattr(suite_module, "rsi", indicator(60.0))
    monkeypatch.setattr(suite_module, "session_vwap", indicator(100.0))
    monkeypatch.setattr(suite_module, "relative_volume", indicator(2.0))
    monkeypatch.setattr(suite_module, "macd_histogram", indicator(1.0))
    bars_15m = pd.DataFrame(
        {"open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 3000.0},
        index=pd.date_range("2026-11-02 00:00:00+00:00", periods=30, freq="15min"),
    )
    monkeypatch.setattr(suite_module, "completed_15m_bars", lambda *args, **kwargs: bars_15m)

    candle_end = index[-1].to_pydatetime() + pd.Timedelta(minutes=5)
    one_index = pd.DatetimeIndex([candle_end - pd.Timedelta(minutes=2), candle_end - pd.Timedelta(minutes=1)])
    one = pd.DataFrame({
        "open": [104.0, 104.5], "high": [104.8, 105.2],
        "low": [103.8, 104.2], "close": [104.5, 105.0],
    }, index=one_index)
    candidates = SignalSuite(adx_min=18, rvol_min=1.5).evaluate("RELIANCE", frame, one)
    assert any(candidate.module == "MTF_TREND_ALIGNMENT" for candidate in candidates)


def test_pullback_recovery_fails_closed_when_previous_close_is_non_finite(monkeypatch):
    import app.strategies.signal_suite as suite_module

    index = pd.date_range("2026-11-02 03:45:00+00:00", periods=30, freq="5min")
    close = [100.0] * 28 + [float("nan"), 105.0]
    frame = pd.DataFrame({
        "open": [100.0] * 29 + [104.0],
        "high": [101.0] * 29 + [106.0],
        "low": [99.0] * 29 + [103.0],
        "close": close,
        "volume": [1000.0] * 30,
    }, index=index)

    def indicator(value):
        return lambda series, *args, **kwargs: pd.Series(value, index=series.index, dtype=float)

    monkeypatch.setattr(suite_module, "ema", lambda series, period: pd.Series(
        102.0 if period == 9 else 100.0, index=series.index
    ))
    monkeypatch.setattr(suite_module, "atr", indicator(1.0))
    monkeypatch.setattr(suite_module, "adx", indicator(30.0))
    monkeypatch.setattr(suite_module, "rsi", indicator(60.0))
    monkeypatch.setattr(suite_module, "session_vwap", indicator(100.0))
    monkeypatch.setattr(suite_module, "relative_volume", indicator(2.0))
    monkeypatch.setattr(suite_module, "macd_histogram", indicator(1.0))
    monkeypatch.setattr(
        suite_module, "completed_15m_bars",
        lambda *args, **kwargs: pd.DataFrame(columns=["open", "high", "low", "close", "volume"]),
    )

    candle_end = index[-1].to_pydatetime() + pd.Timedelta(minutes=5)
    one_index = pd.DatetimeIndex([
        candle_end - pd.Timedelta(minutes=2),
        candle_end - pd.Timedelta(minutes=1),
    ])
    one = pd.DataFrame({
        "open": [103.0, 104.0], "high": [104.5, 105.5],
        "low": [102.5, 103.5], "close": [104.0, 105.0],
    }, index=one_index)

    candidates = SignalSuite(adx_min=18, rvol_min=1.5).evaluate("RELIANCE", frame, one)
    assert all(candidate.module != "PULLBACK_RECOVERY" for candidate in candidates)
