from pathlib import Path

import pandas as pd

from .metrics import summarize, summarize_by_module


def export_reports(trades, outdir):
    path = Path(outdir)
    path.mkdir(parents=True, exist_ok=True)
    trades.to_csv(path / "trades.csv", index=False)

    summary = summarize(trades)
    pd.DataFrame([summary]).to_csv(path / "strategy_summary.csv", index=False)
    module_summary = summarize_by_module(trades)
    pd.DataFrame(
        [{"module": module, **metrics} for module, metrics in module_summary.items()]
    ).to_csv(path / "module_summary.csv", index=False)

    if not trades.empty:
        trades.groupby("symbol").net_pnl.agg(
            ["count", "sum", "mean"]
        ).reset_index().to_csv(path / "symbol_summary.csv", index=False)
        monthly = trades.copy()
        local_timestamps = pd.to_datetime(monthly.timestamp, utc=True).dt.tz_convert("Asia/Kolkata").dt.tz_localize(None)
        monthly["month"] = local_timestamps.dt.to_period("M").astype(str)
        monthly.groupby("month").net_pnl.agg(
            ["count", "sum"]
        ).reset_index().to_csv(path / "monthly_summary.csv", index=False)
    else:
        pd.DataFrame().to_csv(path / "symbol_summary.csv", index=False)
        pd.DataFrame().to_csv(path / "monthly_summary.csv", index=False)

    return summary
