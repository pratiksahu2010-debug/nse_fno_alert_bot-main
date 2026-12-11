"""Run the shared Hybrid CALL/PUT strategy against a ZIP of 5m CSV files."""
import argparse
import json
import zipfile
from pathlib import Path

import pandas as pd

from app.backtesting.hybrid import HybridBacktestEngine, build_hybrid_report
from scripts.run_backtest import load_ohlcv


def main():
    parser = argparse.ArgumentParser(description="Hybrid CALL/PUT 5m underlying replay")
    parser.add_argument("--zip", required=True, help="ZIP containing one CSV per symbol")
    parser.add_argument("--out", default="reports/hybrid")
    parser.add_argument("--timezone", default="Asia/Kolkata")
    parser.add_argument("--cost-pct", type=float, default=0.0004,
                        help="Round-trip underlying cost as a fraction of entry; default 0.04%%")
    args = parser.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    engine = HybridBacktestEngine(timezone_name=args.timezone, cost_pct=args.cost_pct)
    frames = []
    session_days = set()
    observed_session_days = set()
    total_bars = 0
    with zipfile.ZipFile(args.zip) as archive:
        names = [name for name in archive.namelist() if name.lower().endswith(".csv") and not name.startswith("__MACOSX/")]
        for name in sorted(names):
            symbol = Path(name).stem.upper()
            with archive.open(name) as handle:
                frame = pd.read_csv(handle)
            tmp = out / f".{symbol}.input.csv"
            frame.to_csv(tmp, index=False)
            try:
                history = load_ohlcv(tmp, args.timezone)
            finally:
                tmp.unlink(missing_ok=True)
            if len(history):
                local = history.index.tz_convert(args.timezone)
                observed_session_days.update(local.date.tolist())
                daily_counts = pd.Series(1, index=local.date).groupby(level=0).sum()
                # Ignore short special-session data (e.g. Muhurat) in regular-session signals/day.
                session_days.update(day for day, count in daily_counts.items() if int(count) >= 30)
                total_bars += len(history)
            if len(history) < 40:
                continue
            trades = engine.run(history, symbol)
            if not trades.empty:
                frames.append(trades)
    all_trades = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if not all_trades.empty:
        all_trades = all_trades.sort_values(["timestamp", "symbol"]).reset_index(drop=True)
    all_trades.to_csv(out / "hybrid_trades.csv", index=False)
    report = build_hybrid_report(all_trades, args.timezone, session_days)
    report["DATASET"] = {
        "symbols": len(names), "bars": total_bars,
        "regular_sessions": len(session_days),
        "observed_sessions": len(observed_session_days),
        "excluded_short_sessions": sorted(str(day) for day in observed_session_days - session_days),
        "cost_assumption": f"{args.cost_pct * 100:.4f}% round-trip of underlying entry",
    }
    (out / "hybrid_report.json").write_text(json.dumps(report, indent=2, allow_nan=False), encoding="utf-8")
    print(json.dumps(report, indent=2, allow_nan=False))
    print(f"Trades CSV: {out / 'hybrid_trades.csv'}")
    print(f"Report JSON: {out / 'hybrid_report.json'}")


if __name__ == "__main__":
    main()
