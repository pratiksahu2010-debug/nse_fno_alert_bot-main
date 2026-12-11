import pandas as pd

from app.backtesting.engine import BacktestEngine
from app.backtesting.metrics import summarize_by_module


class CaptureSuite:
    def __init__(self):
        self.max_seen_end = None
        self.calls = 0

    def evaluate(self, symbol, five, one):
        self.calls += 1
        if len(one):
            self.max_seen_end = one.index[-1] + pd.Timedelta(minutes=1)
            assert self.max_seen_end <= five.index[-1] + pd.Timedelta(minutes=5)
        return []

    def mark_persisted(self, signal):
        raise AssertionError("no candidates expected in this test")


def test_signal_suite_backtest_never_passes_future_one_minute_bars():
    five_index = pd.date_range("2026-11-02 03:45:00+00:00", periods=35, freq="5min")
    one_index = pd.date_range("2026-11-02 03:45:00+00:00", periods=175, freq="1min")
    five = pd.DataFrame({
        "open": 100.0, "high": 101.0, "low": 99.0,
        "close": 100.5, "volume": 1000.0,
    }, index=five_index)
    one = pd.DataFrame({
        "open": 100.0, "high": 100.5, "low": 99.5,
        "close": 100.2, "volume": 100.0,
    }, index=one_index)
    suite = CaptureSuite()
    engine = BacktestEngine(signal_suite=suite)
    result = engine.run_signal_suite(five, one, "ABC")
    assert result.empty
    assert suite.calls > 0


def test_per_module_summary_keeps_strategy_results_separate():
    trades = pd.DataFrame([
        {"module": "A", "net_pnl": 10.0, "gross_pnl": 12.0, "entry": 100.0, "entry_exec": 100.0, "sl": 95.0, "holding_minutes": 5},
        {"module": "A", "net_pnl": -5.0, "gross_pnl": -3.0, "entry": 100.0, "entry_exec": 100.0, "sl": 95.0, "holding_minutes": 10},
        {"module": "B", "net_pnl": 8.0, "gross_pnl": 9.0, "entry": 100.0, "entry_exec": 100.0, "sl": 95.0, "holding_minutes": 7},
    ])
    summary = summarize_by_module(trades)
    assert summary["A"]["total_trades"] == 2
    assert summary["A"]["wins"] == 1
    assert summary["B"]["total_trades"] == 1
    assert summary["B"]["win_rate"] == 100.0
    assert summary["A"]["average_loss_pct"] == 5.0



def test_intraday_backtest_closes_at_session_end_without_overnight_lookahead():
    from datetime import timedelta
    from app.signals.models import Signal

    index = pd.DatetimeIndex([
        pd.Timestamp("2026-11-02 03:45:00+00:00"),
        pd.Timestamp("2026-11-02 03:50:00+00:00"),
        pd.Timestamp("2026-11-02 03:55:00+00:00"),
        pd.Timestamp("2026-11-03 03:45:00+00:00"),
    ])
    frame = pd.DataFrame({
        "open": [100.0, 100.0, 101.0, 101.0],
        "high": [101.0, 101.2, 101.5, 120.0],
        "low": [99.0, 99.5, 100.0, 100.0],
        "close": [100.0, 101.0, 101.3, 119.0],
        "volume": [1000.0] * 4,
    }, index=index)
    signal = Signal.create(
        "ABC", "BIG_MOMENTUM", "CALL", "BULLISH_MOMENTUM",
        index[0].to_pydatetime() + timedelta(minutes=5), 100.0,
        {"atr": 1.0, "structure_low": 98.0, "structure_high": 102.0},
    )
    trade = BacktestEngine()._simulate(frame, 0, signal, "ABC")
    assert trade is not None
    assert trade["reason"] == "EOD"
    assert trade["exit_timestamp"].date() == index[2].date()
    assert trade["exit"] == 101.3



def test_backtest_export_writes_per_module_summary(tmp_path):
    from app.backtesting.csv_export import export_reports

    trades = pd.DataFrame([
        {"module": "BIG_MOMENTUM", "symbol": "ABC", "net_pnl": 10.0, "gross_pnl": 12.0,
         "entry": 100.0, "entry_exec": 100.0, "sl": 95.0, "timestamp": "2026-11-02T04:00:00Z",
         "holding_minutes": 5},
        {"module": "VOLUME_BREAKOUT", "symbol": "ABC", "net_pnl": -5.0, "gross_pnl": -3.0,
         "entry": 100.0, "entry_exec": 100.0, "sl": 95.0, "timestamp": "2026-11-02T04:05:00Z",
         "holding_minutes": 5},
    ])
    export_reports(trades, tmp_path)
    report = pd.read_csv(tmp_path / "module_summary.csv")
    assert set(report.module) == {"BIG_MOMENTUM", "VOLUME_BREAKOUT"}



def test_backtest_csv_loader_localizes_naive_nse_timestamps_as_ist(tmp_path):
    from scripts.run_backtest import load_ohlcv

    source = tmp_path / "bars.csv"
    pd.DataFrame([{
        "timestamp": "2026-11-02 09:15:00",
        "open": 100, "high": 101, "low": 99, "close": 100.5, "volume": 1000,
    }]).to_csv(source, index=False)
    loaded = load_ohlcv(source)
    assert loaded.index[0] == pd.Timestamp("2026-11-02 03:45:00+00:00")


def test_backtest_csv_loader_preserves_explicit_timestamp_timezone(tmp_path):
    from scripts.run_backtest import load_ohlcv

    source = tmp_path / "bars.csv"
    pd.DataFrame([{
        "timestamp": "2026-11-02T09:15:00+05:30",
        "open": 100, "high": 101, "low": 99, "close": 100.5, "volume": 1000,
    }]).to_csv(source, index=False)
    loaded = load_ohlcv(source)
    assert loaded.index[0] == pd.Timestamp("2026-11-02 03:45:00+00:00")



def test_backtest_csv_loader_rejects_invalid_ohlc_bounds(tmp_path):
    import pytest
    from scripts.run_backtest import load_ohlcv

    source = tmp_path / "bad-bars.csv"
    pd.DataFrame([{
        "timestamp": "2026-11-02 09:15:00",
        "open": 100, "high": 99, "low": 98, "close": 100.5, "volume": 1000,
    }]).to_csv(source, index=False)
    with pytest.raises(SystemExit, match="invalid OHLC candle bounds"):
        load_ohlcv(source)



class CompetingSuite:
    def __init__(self):
        self.persisted = []

    def evaluate(self, symbol, five, one):
        if len(five) != 30:
            return []
        from app.signals.models import Signal
        stamp = five.index[-1].to_pydatetime() + pd.Timedelta(minutes=5)
        metadata = {"atr": 1.0, "structure_low": 98.0, "structure_high": 102.0}
        return [
            Signal.create(symbol, "BIG_MOMENTUM", "CALL", "BULLISH", stamp, 100.0, metadata),
            Signal.create(symbol, "VOLUME_BREAKOUT", "CALL", "BREAKOUT", stamp, 100.0, metadata),
        ]

    def mark_persisted(self, signal):
        self.persisted.append(signal.module)


def test_signal_suite_combined_replay_never_opens_overlapping_same_symbol_trades():
    five_index = pd.date_range("2026-11-02 03:45:00+00:00", periods=35, freq="5min")
    one_index = pd.date_range("2026-11-02 03:45:00+00:00", periods=175, freq="1min")
    five = pd.DataFrame({
        "open": 100.0, "high": 101.0, "low": 99.0,
        "close": 100.5, "volume": 1000.0,
    }, index=five_index)
    one = pd.DataFrame({
        "open": 100.0, "high": 100.5, "low": 99.5,
        "close": 100.2, "volume": 100.0,
    }, index=one_index)
    suite = CompetingSuite()
    result = BacktestEngine(signal_suite=suite).run_signal_suite(five, one, "ABC")
    assert len(result) == 1
    assert result.iloc[0].module == "BIG_MOMENTUM"
    assert suite.persisted == ["BIG_MOMENTUM"]


def test_signal_suite_replay_rejects_duplicate_timestamps():
    import pytest
    index = pd.date_range("2026-11-02 03:45:00+00:00", periods=35, freq="5min")
    five = pd.DataFrame({
        "open": 100.0, "high": 101.0, "low": 99.0,
        "close": 100.5, "volume": 1000.0,
    }, index=index)
    five = pd.concat([five, five.iloc[[-1]]])
    one_index = pd.date_range("2026-11-02 03:45:00+00:00", periods=175, freq="1min")
    one = pd.DataFrame({
        "open": 100.0, "high": 100.5, "low": 99.5,
        "close": 100.2, "volume": 100.0,
    }, index=one_index)
    with pytest.raises(ValueError, match="duplicate candle timestamps"):
        BacktestEngine().run_signal_suite(five, one, "ABC")
