"""Shared live/backtest Hybrid CALL/PUT strategy; underlying-only, completed 5m bars."""
from dataclasses import dataclass
from datetime import time, timedelta
from math import isfinite
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from ..signals.models import Signal

IST = ZoneInfo("Asia/Kolkata")
MODULE = "HYBRID_CALL_PUT"


@dataclass(frozen=True)
class HybridConfig:
    enable_put: bool = True
    enable_call: bool = True
    adx_min: float = 30.0
    rsi_put_min: float = 35.0
    rsi_put_max: float = 50.0
    rsi_call_min: float = 55.0
    rsi_call_max: float = 62.0
    ema_gap_max_pct: float = 0.05
    atr_pct_max: float = 0.40
    vwap_dist_max_pct_call: float = 0.30
    vwap_dist_tier_pct: float = 0.30
    rvol_min_call: float = 1.0
    rvol_tier_min: float = 1.0
    window_start: str = "10:00"
    window_end: str = "14:00"
    sl_atr_mult: float = 1.5
    tp_atr_mult: float = 3.0
    exit_time: str = "15:15"
    cooldown_minutes: float = 30.0
    paper_mode: bool = True

    def __post_init__(self):
        if self.sl_atr_mult <= 0 or self.tp_atr_mult <= 0:
            raise ValueError("ATR risk multipliers must be positive")
        if self.cooldown_minutes < 0:
            raise ValueError("cooldown_minutes cannot be negative")
        if self.rsi_put_min > self.rsi_put_max or self.rsi_call_min > self.rsi_call_max:
            raise ValueError("RSI minimum cannot exceed maximum")
        time.fromisoformat(self.window_start)
        time.fromisoformat(self.window_end)
        time.fromisoformat(self.exit_time)


def _session_dates(index, timezone_name="Asia/Kolkata"):
    if not isinstance(index, pd.DatetimeIndex):
        raise TypeError("Hybrid strategy requires a DatetimeIndex")
    local = index.tz_localize(timezone_name) if index.tz is None else index.tz_convert(timezone_name)
    return pd.Series(local.date, index=index), local


def _wilder(series, period):
    return series.ewm(alpha=1.0 / period, adjust=False, min_periods=period).mean()


def hybrid_indicators(df, period=14, timezone_name="Asia/Kolkata"):
    """Compute the specified indicators; EMA is continuous, daily-reset indicators honor session boundaries."""
    required = {"open", "high", "low", "close", "volume"}
    missing = required.difference(df.columns)
    if missing:
        raise ValueError(f"Missing OHLCV columns: {sorted(missing)}")
    if not isinstance(df.index, pd.DatetimeIndex):
        raise TypeError("Hybrid indicators require a DatetimeIndex")
    frame = df.sort_index().copy()
    dates, local = _session_dates(frame.index, timezone_name)
    if frame.index.has_duplicates:
        raise ValueError("Duplicate candle timestamps are not allowed")

    close = frame["close"].astype(float)
    high = frame["high"].astype(float)
    low = frame["low"].astype(float)
    volume = frame["volume"].astype(float).clip(lower=0)

    out = pd.DataFrame(index=frame.index)
    out["ema9"] = close.ewm(span=9, adjust=False, min_periods=9).mean()
    out["ema21"] = close.ewm(span=21, adjust=False, min_periods=21).mean()

    typical = (high + low + close) / 3.0
    pv = typical * volume
    cum_pv = pv.groupby(dates, sort=False).cumsum()
    cum_vol = volume.groupby(dates, sort=False).cumsum()
    out["vwap"] = cum_pv / cum_vol.where(cum_vol > 0)

    prev_close = close.shift(1)
    first_bar = dates.ne(dates.shift(1))
    change = close.diff().mask(first_bar, 0.0)
    gains = change.clip(lower=0)
    losses = (-change).clip(lower=0)
    avg_gain = _wilder(gains, period)
    avg_loss = _wilder(losses, period)
    rs = avg_gain / avg_loss.replace(0, np.nan)
    rsi = 100.0 - 100.0 / (1.0 + rs)
    rsi = rsi.mask((avg_loss == 0) & (avg_gain > 0), 100.0)
    rsi = rsi.mask((avg_gain == 0) & (avg_loss > 0), 0.0)
    rsi = rsi.mask((avg_gain == 0) & (avg_loss == 0), 50.0)
    out["rsi"] = rsi

    tr = pd.concat(
        [(high - low).abs(), (high - prev_close).abs(), (low - prev_close).abs()],
        axis=1,
    ).max(axis=1)
    tr = tr.mask(first_bar, (high - low).abs())
    atr = _wilder(tr, period)
    out["atr"] = atr

    up_move = high.diff()
    down_move = -low.diff()
    plus_dm = up_move.where((up_move > down_move) & (up_move > 0), 0.0)
    minus_dm = down_move.where((down_move > up_move) & (down_move > 0), 0.0)
    plus_dm = plus_dm.mask(first_bar, 0.0)
    minus_dm = minus_dm.mask(first_bar, 0.0)
    smooth_plus = _wilder(plus_dm, period)
    smooth_minus = _wilder(minus_dm, period)
    out["plus_di"] = 100.0 * smooth_plus / atr.replace(0, np.nan)
    out["minus_di"] = 100.0 * smooth_minus / atr.replace(0, np.nan)
    denom = (out["plus_di"] + out["minus_di"]).replace(0, np.nan)
    dx = 100.0 * (out["plus_di"] - out["minus_di"]).abs() / denom
    out["adx"] = _wilder(dx, period)

    prior_mean = volume.shift(1).rolling(20, min_periods=20).mean()
    out["rvol"] = volume / prior_mean.where(prior_mean > 0)
    out["ema_gap_pct"] = (out["ema9"] - out["ema21"]).abs() / close * 100.0
    out["atr_pct"] = out["atr"] / close * 100.0
    out["vwap_dist_pct"] = (close - out["vwap"]).abs() / close * 100.0
    out["close"] = close
    out["bar_end"] = pd.DatetimeIndex(frame.index) + pd.Timedelta(minutes=5)
    out["local_bar_end"] = out["bar_end"].dt.tz_convert(timezone_name) if out["bar_end"].dt.tz is not None else out["bar_end"].dt.tz_localize(timezone_name)
    return out


class HybridCallPutStrategy:
    name = MODULE

    def __init__(self, config=None, timezone_name="Asia/Kolkata"):
        self.config = config or HybridConfig()
        self.timezone_name = timezone_name
        self.last_signal = {}
        self.rejection_counts = {}
        self.last_rejection_reason = None

    def _reject(self, reason):
        self.last_rejection_reason = reason
        self.rejection_counts[reason] = self.rejection_counts.get(reason, 0) + 1
        return None

    def cooldown_active(self, symbol, direction, at):
        previous = self.last_signal.get((str(symbol).strip().upper(), direction))
        if previous is None or self.config.cooldown_minutes <= 0:
            return False
        return at - previous < timedelta(minutes=self.config.cooldown_minutes)

    def mark_persisted(self, signal):
        self.last_signal[(str(signal.symbol).strip().upper(), signal.direction)] = signal.timestamp

    def mark_closed(self, signal, closed_at=None):
        """Start the same-direction cooldown from the durable exit time."""
        stamp = closed_at or signal.timestamp
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=ZoneInfo("UTC"))
        self.last_signal[(str(signal.symbol).strip().upper(), signal.direction)] = stamp

    def evaluate(self, symbol, df, call_guarded=False, indicators=None):
        """Return at most one candidate on the last completed bar; no partial candles accepted."""
        cfg = self.config
        self.last_rejection_reason = None
        if len(df) < 40:
            return self._reject("INSUFFICIENT_HISTORY")
        ind = indicators if indicators is not None else hybrid_indicators(df, timezone_name=self.timezone_name)
        if len(ind) < 2:
            return self._reject("INSUFFICIENT_INDICATOR_ROWS")
        now = ind.iloc[-1]
        prev = ind.iloc[-2]
        required = ["ema9", "ema21", "vwap", "rsi", "atr", "plus_di", "minus_di", "adx",
                    "rvol", "ema_gap_pct", "atr_pct", "vwap_dist_pct"]
        values = [now[key] for key in required] + [prev["ema9"], prev["ema21"]]
        if any(pd.isna(value) or not isfinite(float(value)) for value in values):
            return self._reject("INDICATORS_UNAVAILABLE_OR_NONFINITE")
        local_end = now["local_bar_end"]
        local_time = local_end.time().replace(tzinfo=None)
        if not (time.fromisoformat(cfg.window_start) <= local_time <= time.fromisoformat(cfg.window_end)):
            return self._reject("OUTSIDE_ENTRY_WINDOW")
        if float(now["ema_gap_pct"]) > cfg.ema_gap_max_pct:
            return self._reject("EMA_GAP_TOO_WIDE")
        if float(now["atr_pct"]) > cfg.atr_pct_max:
            return self._reject("ATR_PERCENT_TOO_HIGH")
        if float(now["adx"]) < cfg.adx_min:
            return self._reject("ADX_BELOW_MINIMUM")

        put_cross = float(now["ema9"]) < float(now["ema21"]) and float(prev["ema9"]) >= float(prev["ema21"])
        call_cross = float(now["ema9"]) > float(now["ema21"]) and float(prev["ema9"]) <= float(prev["ema21"])
        direction = None
        if cfg.enable_put and put_cross and float(now["close"]) < float(now["vwap"]) and float(now["minus_di"]) > float(now["plus_di"]) and cfg.rsi_put_min <= float(now["rsi"]) <= cfg.rsi_put_max:
            direction = "PUT"
        elif cfg.enable_call and not call_guarded and call_cross and float(now["close"]) > float(now["vwap"]) and float(now["plus_di"]) > float(now["minus_di"]) and cfg.rsi_call_min <= float(now["rsi"]) <= cfg.rsi_call_max and float(now["rvol"]) >= cfg.rvol_min_call and float(now["vwap_dist_pct"]) <= cfg.vwap_dist_max_pct_call:
            direction = "CALL"
        if direction is None:
            if call_guarded and cfg.enable_call:
                return self._reject("CALL_PERFORMANCE_GUARD_OR_SETUP_NOT_MET")
            return self._reject("NO_DIRECTIONAL_CROSS_AND_CONFIRMATION")

        if direction == "CALL":
            tier = "A"
        else:
            tier = "A" if (float(now["rvol"]) >= cfg.rvol_tier_min or float(now["vwap_dist_pct"]) <= cfg.vwap_dist_tier_pct) else "B"
        entry = float(now["close"])
        atr_value = float(now["atr"])
        if atr_value <= 0 or entry <= 0:
            return self._reject("INVALID_ENTRY_OR_ATR")
        if direction == "CALL":
            stop = entry - cfg.sl_atr_mult * atr_value
            target = entry + cfg.tp_atr_mult * atr_value
        else:
            stop = entry + cfg.sl_atr_mult * atr_value
            target = entry - cfg.tp_atr_mult * atr_value
        stamp = now["bar_end"].to_pydatetime()
        if stamp.tzinfo is None:
            stamp = stamp.replace(tzinfo=IST)
        stamp = stamp.astimezone(ZoneInfo("UTC"))
        if self.cooldown_active(symbol, direction, stamp):
            return self._reject("SAME_DIRECTION_COOLDOWN_ACTIVE")
        metadata = {
            "tier": tier, "atr": atr_value, "sl": stop, "target": target,
            "rr": cfg.tp_atr_mult / cfg.sl_atr_mult,
            "ema9": float(now["ema9"]), "ema21": float(now["ema21"]),
            "vwap": float(now["vwap"]), "rsi": float(now["rsi"]),
            "adx": float(now["adx"]), "plus_di": float(now["plus_di"]),
            "minus_di": float(now["minus_di"]), "rvol": float(now["rvol"]),
            "ema_gap_pct": float(now["ema_gap_pct"]), "atr_pct": float(now["atr_pct"]),
            "vwap_dist_pct": float(now["vwap_dist_pct"]),
            "paper_mode": bool(cfg.paper_mode),
        }
        return Signal.create(symbol, self.name, direction, f"TIER_{tier}", stamp, entry, metadata)
