import argparse
import numpy as np
import pandas as pd

from app.backtesting.engine import BacktestEngine
from app.backtesting.csv_export import export_reports


def load_ohlcv(path, timezone_name='Asia/Kolkata'):
    frame = pd.read_csv(path)
    required = {"timestamp", "open", "high", "low", "close", "volume"}
    missing = required - set(frame.columns)
    if missing:
        raise SystemExit(f"{path}: missing columns: {sorted(missing)}")
    timestamps = pd.to_datetime(frame["timestamp"], errors="raise")
    if timestamps.dt.tz is None:
        # NSE CSV exports commonly contain naive local timestamps; interpret
        # those as IST rather than silently shifting them as if they were UTC.
        timestamps = timestamps.dt.tz_localize(timezone_name, ambiguous="raise", nonexistent="raise")
    timestamps = timestamps.dt.tz_convert("UTC")
    frame["timestamp"] = timestamps
    for column in ("open", "high", "low", "close", "volume"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    numeric = frame[["open", "high", "low", "close", "volume"]].to_numpy(dtype=float)
    if not np.isfinite(numeric).all():
        raise SystemExit(f"{path}: OHLCV values must all be finite numbers")
    if (frame[["open", "high", "low", "close"]] <= 0).any().any() or (frame["volume"] < 0).any():
        raise SystemExit(f"{path}: prices must be positive and volume cannot be negative")
    if (
        (frame["high"] < frame[["open", "close", "low"]].max(axis=1)).any()
        or (frame["low"] > frame[["open", "close", "high"]].min(axis=1)).any()
    ):
        raise SystemExit(f"{path}: invalid OHLC candle bounds")
    frame = frame.set_index("timestamp").sort_index()
    if frame.index.has_duplicates:
        raise SystemExit(f"{path}: duplicate timestamps are not allowed")
    return frame


def main():
    parser = argparse.ArgumentParser(
        description="Chronological NSE OHLCV backtest (5m legacy or 5m+1m Signal Suite)"
    )
    parser.add_argument("--input", required=True, help="5-minute OHLCV CSV")
    parser.add_argument("--input-1m", help="1-minute confirmation OHLCV CSV (required for SIGNAL_SUITE)")
    parser.add_argument("--index-input", help="NIFTY 5-minute confirmation OHLCV CSV (required for non-NIFTY MOMENTUM_EXPLOSION)")
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--timezone", default="Asia/Kolkata", help="Timezone for naive CSV timestamps")
    parser.add_argument(
        "--module",
        choices=["MOMENTUM_EXPLOSION", "ORB_GAP", "SIGNAL_SUITE"],
        default="MOMENTUM_EXPLOSION",
    )
    parser.add_argument("--out", default="reports")
    parser.add_argument("--slippage-bps", type=float, default=5)
    parser.add_argument("--brokerage", type=float, default=20)
    parser.add_argument("--other-costs", type=float, default=0)
    args = parser.parse_args()

    five_minute = load_ohlcv(args.input, args.timezone)
    engine = BacktestEngine(
        slippage_bps=args.slippage_bps,
        brokerage_per_trade=args.brokerage,
        other_costs_per_trade=args.other_costs,
    )
    if args.module == "SIGNAL_SUITE":
        if not args.input_1m:
            raise SystemExit("--input-1m is required when --module SIGNAL_SUITE")
        one_minute = load_ohlcv(args.input_1m, args.timezone)
        trades = engine.run_signal_suite(five_minute, one_minute, args.symbol)
    elif args.module == "MOMENTUM_EXPLOSION":
        index_frame = None
        if args.index_input:
            index_frame = load_ohlcv(args.index_input, args.timezone)
        if args.symbol.strip().upper() not in {"NIFTY", "NIFTY 50"} and index_frame is None:
            raise SystemExit("--index-input is required for non-NIFTY MOMENTUM_EXPLOSION backtests")
        trades = engine.run_momentum(
            five_minute, args.symbol, index_df=index_frame, timezone_name=args.timezone
        )
    else:
        trades = engine.run_orb(five_minute, args.symbol)

    print(export_reports(trades, args.out))


if __name__ == "__main__":
    main()
