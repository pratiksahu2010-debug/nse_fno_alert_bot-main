"""Momentum Explosion: specified 5m squeeze/breakout with tick-confirmed entries.

Signal-only. All entries require a completed 5m setup followed by 3 seconds
of continuously valid live ticks. This module never places orders.
"""
from datetime import datetime, time, timedelta, timezone
from math import isfinite
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from .indicators import atr, ema, rsi, session_vwap
from ..signals.models import Signal


PARAMS = {
    "timezone": "Asia/Kolkata",
    "timeframe_minutes": 5,
    "entry_start": "09:45",
    "entry_end": "14:45",
    "ema_fast": 9,
    "ema_slow": 21,
    "bb_period": 20,
    "bb_std": 2.0,
    "bb_percentile_lookback": 100,
    "bb_squeeze_percentile": 20.0,
    "rvol_period": 10,
    "adx_period": 14,
    "adx_min": 22.0,
    "adx_rising_bars": 2,
    "rsi_period": 14,
    "atr_period": 14,
    "candle_body_min": 0.60,
    "close_edge_fraction": 0.25,
    "box_lookback": 6,
    "box_max_atr": 2.0,
    "tick_confirm_seconds": 3.0,
    "tick_confirm_max_gap_seconds": 2.0,
    "pending_setup_max_seconds": 300.0,
    "cooldown_minutes": 30,
    "target_1_r": 1.5,
    "target_2_r": 2.5,
    "paper_mode": True,
    "place_orders": False,
    "call_validation": "UNVALIDATED",
    "put_validation": "UNVALIDATED",
}


class MomentumExplosionStrategy:
    name = "MOMENTUM_EXPLOSION"

    def __init__(
        self, fast=9, slow=21, atr_period=14, lookback=6,
        rvol_threshold=1.8, atr_expansion=1.0, cutoff="14:45",
        cooldown=30, adx_min=22, min_score=0,
        timezone_name="Asia/Kolkata", params=None,
    ):
        self.params = {**PARAMS, **(params or {})}
        self.params.update({
            "ema_fast": fast,
            "ema_slow": slow,
            "atr_period": atr_period,
            "box_lookback": lookback,
            "rvol_min": rvol_threshold,
            "entry_end": cutoff,
            "cooldown_minutes": cooldown,
            "adx_min": max(22.0, float(adx_min)),
            "min_score": 0,
            "timezone": timezone_name,
        })
        self.zone = ZoneInfo(self.params["timezone"])
        self.entry_start = time.fromisoformat(self.params["entry_start"])
        self.cutoff = time.fromisoformat(self.params["entry_end"])
        self.cooldown = timedelta(minutes=float(self.params["cooldown_minutes"]))
        self.last_signal = {}
        self.last_exit = {}
        self.daily_counts = {}
        self.pending_tick_setups = {}
        self.evaluation_count = 0
        self.rejection_counts = {}
        self.last_rejection_reason = None

    def _reject(self, reason):
        self.last_rejection_reason = reason
        self.rejection_counts[reason] = self.rejection_counts.get(reason, 0) + 1
        return None

    @staticmethod
    def _number(value):
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        return number if isfinite(number) else None

    @staticmethod
    def _directional_indicators(df, period):
        up, down = df.high.diff(), -df.low.diff()
        plus_dm = up.where((up > down) & (up > 0), 0.0)
        minus_dm = down.where((down > up) & (down > 0), 0.0)
        previous = df.close.shift(1)
        tr = pd.concat([
            (df.high - df.low).abs(),
            (df.high - previous).abs(),
            (df.low - previous).abs(),
        ], axis=1).max(axis=1)
        smooth = tr.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
        plus = 100 * plus_dm.ewm(alpha=1 / period, adjust=False, min_periods=period).mean() / smooth.replace(0, np.nan)
        minus = 100 * minus_dm.ewm(alpha=1 / period, adjust=False, min_periods=period).mean() / smooth.replace(0, np.nan)
        dx = 100 * (plus - minus).abs() / (plus + minus).replace(0, np.nan)
        adx_line = dx.ewm(alpha=1 / period, adjust=False, min_periods=period).mean()
        return adx_line, plus, minus

    @staticmethod
    def _candle_quality(direction, op, high, low, close, body_min=0.60, edge_fraction=0.25):
        """Require a directional body and a close in the correct edge of range."""
        if direction not in {"CALL", "PUT"} or high <= low:
            return False
        body = abs(close - op) / (high - low)
        close_location = (close - low) / (high - low)
        if direction == "CALL":
            return close > op and body >= body_min and close_location >= 1 - edge_fraction
        return close < op and body >= body_min and close_location <= edge_fraction

    def _relative_volume(self, df):
        """Current 5m volume / mean of prior 10 sessions' same time slot."""
        period = int(self.params["rvol_period"])
        if not isinstance(df.index, pd.DatetimeIndex) or df.index.tz is None:
            return pd.Series(np.nan, index=df.index, dtype=float)
        local = df.index.tz_convert(self.zone)
        slots = pd.Series(local.strftime("%H:%M"), index=df.index)
        baseline = df.volume.groupby(slots, sort=False).transform(
            lambda values: values.shift(1).rolling(period, min_periods=period).mean()
        )
        return df.volume / baseline.where(baseline > 0)

    def evaluate(
        self, symbol, df, index_df=None, gap_pct=None,
        previous_day_high=None, previous_day_low=None,
        stock_change_pct=None, nifty_change_pct=None,
        is_index=None,
    ):
        """Return an unconfirmed setup candidate; live ticks must confirm it."""
        self.evaluation_count += 1
        self.last_rejection_reason = None
        p = self.params
        minimum = max(
            p["ema_slow"] + 3,
            p["bb_period"] + p["bb_percentile_lookback"] + 2,
            p["box_lookback"] + 3,
            p["atr_period"] + 5,
            p["adx_period"] * 2 + p["adx_rising_bars"] + 2,
        )
        required = {"open", "high", "low", "close", "volume"}
        if df is None or len(df) < minimum or not required.issubset(df.columns):
            return self._reject("INSUFFICIENT_HISTORY_OR_COLUMNS")
        if not isinstance(df.index, pd.DatetimeIndex) or df.index.tz is None:
            return self._reject("INVALID_OR_NAIVE_CANDLE_INDEX")
        if df.index.has_duplicates or not df.index.is_monotonic_increasing:
            return self._reject("DUPLICATE_OR_UNSORTED_CANDLES")
        if not np.isfinite(df[list(required)].to_numpy(dtype=float)).all():
            return self._reject("NON_FINITE_OHLCV")

        candle = df.iloc[-1]
        candle_start = candle.name.to_pydatetime()
        candle_end = candle_start + timedelta(minutes=5)
        local_end = candle_end.astimezone(self.zone)
        local_time = local_end.time().replace(tzinfo=None)
        if local_time < self.entry_start or local_time > self.cutoff:
            return self._reject("OUTSIDE_ENTRY_WINDOW")

        fast = self._number(ema(df.close, p["ema_fast"]).iloc[-1])
        slow = self._number(ema(df.close, p["ema_slow"]).iloc[-1])
        atr_line = atr(df, p["atr_period"])
        atr_now = self._number(atr_line.iloc[-1])
        atr_prev = self._number(atr_line.iloc[-2])
        adx_line, plus_di, minus_di = self._directional_indicators(df, p["adx_period"])
        adx_now = self._number(adx_line.iloc[-1])
        adx_two_ago = self._number(adx_line.iloc[-1 - p["adx_rising_bars"]])
        di_plus = self._number(plus_di.iloc[-1])
        di_minus = self._number(minus_di.iloc[-1])
        rsi_now = self._number(rsi(df, p["rsi_period"]).iloc[-1])
        vwap_line = session_vwap(df, str(self.zone))
        vwap = self._number(vwap_line.iloc[-1])
        vwap_three_ago = self._number(vwap_line.iloc[-4]) if len(vwap_line) >= 4 else None
        rvol = self._number(self._relative_volume(df).iloc[-1])
        close, op = self._number(candle.close), self._number(candle.open)
        high, low = self._number(candle.high), self._number(candle.low)
        values = (
            fast, slow, atr_now, atr_prev, adx_now, adx_two_ago,
            di_plus, di_minus, rsi_now, vwap, vwap_three_ago,
            rvol, close, op, high, low,
        )
        if any(value is None for value in values) or min(atr_now, atr_prev) <= 0 or high <= low:
            return self._reject("INDICATOR_WARMUP_OR_INVALID_CANDLE")

        if adx_now < p["adx_min"] or adx_now <= adx_two_ago:
            return self._reject("ADX_BELOW_22_OR_NOT_RISING_VS_TWO_CANDLES")
        if atr_now <= atr_prev:
            return self._reject("ATR_NOT_EXPANDING")

        mid = df.close.rolling(p["bb_period"], min_periods=p["bb_period"]).mean()
        std = df.close.rolling(p["bb_period"], min_periods=p["bb_period"]).std(ddof=0)
        width = (2 * p["bb_std"] * std) / mid.abs().replace(0, np.nan)
        prior_width = self._number(width.iloc[-2])
        current_width = self._number(width.iloc[-1])
        sample = width.iloc[-(p["bb_percentile_lookback"] + 2):-2].dropna()
        if len(sample) < p["bb_percentile_lookback"]:
            return self._reject("INSUFFICIENT_100_CANDLE_BB_HISTORY")
        squeeze_limit = float(np.nanpercentile(sample, p["bb_squeeze_percentile"]))
        if prior_width is None or current_width is None or prior_width > squeeze_limit or current_width <= prior_width:
            return self._reject("BB_WIDTH_NOT_SQUEEZED_AND_EXPANDING")

        call_candle = self._candle_quality(
            "CALL", op, high, low, close,
            p["candle_body_min"], p["close_edge_fraction"],
        )
        put_candle = self._candle_quality(
            "PUT", op, high, low, close,
            p["candle_body_min"], p["close_edge_fraction"],
        )

        box = df.iloc[-p["box_lookback"] - 1:-1]
        box_high = self._number(box.high.max())
        box_low = self._number(box.low.min())
        if box_high is None or box_low is None or box_high <= box_low:
            return self._reject("SIX_CANDLE_BOX_INVALID")
        if box_high - box_low > p["box_max_atr"] * atr_now:
            return self._reject("SIX_CANDLE_BOX_EXCEEDS_2_ATR")

        symbol_key = str(symbol).strip().upper()
        if is_index is None:
            is_index = symbol_key in {"NIFTY", "BANKNIFTY"}
        required_rvol = (
            (1.5 if is_index else 1.8) if fast > slow
            else (1.3 if is_index else 1.5)
        )
        if rvol < required_rvol:
            return self._reject("RVOL_BELOW_DIRECTION_AND_ASSET_THRESHOLD")

        direction = None
        if (
            fast > slow and close > vwap
            and rsi_now > 50.0
            and di_plus > di_minus and call_candle
        ):
            direction = "CALL"
        elif (
            fast < slow and close < vwap
            and rsi_now < 50.0
            and di_minus > di_plus and put_candle
        ):
            direction = "PUT"
        if direction is None:
            return self._reject("EMA_VWAP_RSI_DI_OR_CANDLE_QUALITY_FAILED")

        if direction == "CALL" and vwap < vwap_three_ago:
            return self._reject("CALL_VWAP_NOT_RISING")
        if direction == "PUT" and vwap > vwap_three_ago:
            return self._reject("PUT_VWAP_NOT_FALLING")

        pdh = self._number(previous_day_high)
        pdl = self._number(previous_day_low)
        if pdh is None or pdl is None:
            return self._reject("PREVIOUS_DAY_HIGH_LOW_UNAVAILABLE")
        # Reject only when the previous-day level is immediately overhead/underfoot.
        if direction == "CALL" and 0 <= pdh - close <= 0.5 * atr_now:
            return self._reject("PREVIOUS_DAY_HIGH_OBSTACLE")
        if direction == "PUT" and 0 <= close - pdl <= 0.5 * atr_now:
            return self._reject("PREVIOUS_DAY_LOW_OBSTACLE")

        if not is_index:
            stock_move = self._number(stock_change_pct)
            nifty_move = self._number(nifty_change_pct)
            if stock_move is None or nifty_move is None or index_df is None:
                return self._reject("STOCK_RELATIVE_STRENGTH_CONTEXT_UNAVAILABLE")
            relative_strength = stock_move - nifty_move
            if "vwap" not in index_df.columns:
                return self._reject("NIFTY_FUTURE_VWAP_UNAVAILABLE")
            nifty_close = self._number(index_df.close.iloc[-1])
            nifty_vwap = self._number(index_df.vwap.iloc[-1])
            if nifty_close is None or nifty_vwap is None:
                return self._reject("NIFTY_FUTURE_VWAP_INVALID")
            if direction == "CALL" and (relative_strength < 0.3 or nifty_close <= nifty_vwap):
                return self._reject("STOCK_CALL_RELATIVE_STRENGTH_OR_NIFTY_VWAP_FAILED")
            if direction == "PUT" and (relative_strength > -0.3 or nifty_close >= nifty_vwap):
                return self._reject("STOCK_PUT_RELATIVE_STRENGTH_OR_NIFTY_VWAP_FAILED")
        else:
            relative_strength = None

        if self.cooldown_active(symbol_key, direction, candle_end):
            return self._reject("POST_EXIT_SAME_DIRECTION_COOLDOWN_ACTIVE")

        metadata = {
            "atr": atr_now,
            "adx": adx_now,
            "rsi": rsi_now,
            "di_plus": di_plus,
            "di_minus": di_minus,
            "ema_fast": fast,
            "ema_slow": slow,
            "vwap": vwap,
            "vwap_three_candles_ago": vwap_three_ago,
            "rvol": rvol,
            "rvol_required": required_rvol,
            "bb_width": current_width,
            "bb_squeeze_threshold": squeeze_limit,
            "squeeze_release": True,
            "box_high": box_high,
            "box_low": box_low,
            "candle_open": op,
            "previous_day_high": pdh,
            "previous_day_low": pdl,
            "relative_strength": relative_strength,
            "stock_change_pct": stock_change_pct,
            "nifty_change_pct": nifty_change_pct,
            "tick_confirmation_required": True,
            "tick_confirmation_seconds": p["tick_confirm_seconds"],
            "paper_mode": True,
            "order_placement": False,
            "primary_timeframe": "5m",
        }
        return Signal.create(
            symbol, self.name, direction, "MOMENTUM_EXPLOSION_BREAKOUT",
            candle_end, close, metadata,
        )

    def confirm_tick(self, tick):
        """Return a signal only after 3 seconds of continuously valid ticks."""
        symbol = None
        for key, pending in list(self.pending_tick_setups.items()):
            if pending["instrument_key"] == tick.instrument_key:
                symbol = key
                break
        if symbol is None:
            return None
        pending = self.pending_tick_setups[symbol]
        signal = pending["signal"]
        meta = signal.metadata
        stamp = tick.timestamp
        if stamp.tzinfo is None:
            self.pending_tick_setups.pop(symbol, None)
            return None
        elapsed_from_setup = (stamp - signal.timestamp).total_seconds()
        if elapsed_from_setup < 0 or elapsed_from_setup > self.params["pending_setup_max_seconds"]:
            self.pending_tick_setups.pop(symbol, None)
            return None
        local_tick_time = stamp.astimezone(self.zone).time().replace(tzinfo=None)
        if local_tick_time < self.entry_start or local_tick_time > self.cutoff:
            self.pending_tick_setups.pop(symbol, None)
            return None
        try:
            price = float(tick.price)
            atr_value = float(meta["atr"])
            vwap_value = float(meta["vwap"])
            box_high = float(meta["box_high"])
            box_low = float(meta["box_low"])
            candle_open = float(meta["candle_open"])
        except (TypeError, ValueError, KeyError, OverflowError):
            self.pending_tick_setups.pop(symbol, None)
            return None
        if not all(isfinite(v) for v in (price, atr_value, vwap_value, box_high, box_low, candle_open)):
            self.pending_tick_setups.pop(symbol, None)
            return None
        if signal.direction == "CALL":
            valid = (
                box_high + 0.1 * atr_value < price <= box_high + 0.5 * atr_value
                and price > vwap_value
                and price - candle_open >= 0.6 * atr_value
                and price - vwap_value <= 2.5 * atr_value
            )
        else:
            valid = (
                box_low - 0.7 * atr_value <= price < box_low - 0.1 * atr_value
                and price < vwap_value
                and candle_open - price >= 0.5 * atr_value
                and vwap_value - price <= 3.0 * atr_value
            )
        pdh = float(meta.get("previous_day_high", 0) or 0)
        pdl = float(meta.get("previous_day_low", 0) or 0)
        if signal.direction == "CALL" and 0 <= pdh - price <= 0.5 * atr_value:
            valid = False
        if signal.direction == "PUT" and 0 <= price - pdl <= 0.5 * atr_value:
            valid = False
        if not valid:
            pending["first_valid_at"] = None
            pending["last_valid_at"] = None
            return None
        if pending["last_valid_at"] is not None:
            gap = (stamp - pending["last_valid_at"]).total_seconds()
            if gap > float(self.params["tick_confirm_max_gap_seconds"]) or gap < 0:
                pending["first_valid_at"] = stamp
        if pending["first_valid_at"] is None:
            pending["first_valid_at"] = stamp
        pending["last_valid_at"] = stamp
        duration = (stamp - pending["first_valid_at"]).total_seconds()
        if duration < float(self.params["tick_confirm_seconds"]):
            return None
        confirmed_meta = dict(meta)
        stop = price - atr_value if signal.direction == "CALL" else price + atr_value
        target_1 = price + 1.5 * atr_value if signal.direction == "CALL" else price - 1.3 * atr_value
        confirmed_meta.update({
            "stop_loss": stop,
            "target_1": target_1,
            "target_1_r": 1.5 if signal.direction == "CALL" else 1.3,
            "target_2_r": 2.5,
            "risk_per_unit": atr_value,
            "tick_confirmed": True,
            "tick_confirmation_duration_seconds": round(duration, 3),
            "tick_confirmation_price": price,
            "paper_mode": True,
            "order_placement": False,
        })
        self.pending_tick_setups.pop(symbol, None)
        return Signal.create(
            signal.symbol, signal.module, signal.direction, signal.setup,
            stamp, price, confirmed_meta,
        )

    def arm_tick_confirmation(self, signal, instrument_key):
        self.pending_tick_setups[signal.symbol] = {
            "signal": signal,
            "instrument_key": instrument_key,
            "first_valid_at": None,
            "last_valid_at": None,
        }

    def cooldown_active(self, symbol, direction, at):
        """Apply the 30-minute post-exit cooldown only to the same direction."""
        previous_exit = self.last_exit.get((str(symbol).strip().upper(), direction))
        return bool(previous_exit and at - previous_exit < self.cooldown)

    def mark_persisted(self, signal):
        self.last_signal[signal.symbol] = signal.timestamp
        day = signal.timestamp.astimezone(self.zone).date().isoformat()
        key = (signal.symbol, day)
        self.daily_counts[key] = self.daily_counts.get(key, 0) + 1

    def mark_closed(self, signal, closed_at=None):
        """Start the 30-minute cooldown from the persisted completed exit time."""
        if signal is not None:
            stamp = closed_at or datetime.now(timezone.utc)
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            self.last_exit[(signal.symbol, signal.direction)] = stamp
