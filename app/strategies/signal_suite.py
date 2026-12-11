"""Deterministic seven-setup NSE signal suite.

The suite is deliberately separate from the legacy ORB/Momentum modules. It
only consumes completed 5m bars and requires a recent completed 1m directional
confirmation. It never places orders.
"""
from datetime import time, timedelta
from math import isfinite
from zoneinfo import ZoneInfo

import pandas as pd

from .indicators import (
    adx, atr, completed_15m_bars, ema, macd_histogram,
    relative_volume, rsi, session_vwap,
)
from ..signals.models import Signal


class SignalSuite:
    MODULES = (
        "BIG_MOMENTUM",
        "VOLUME_BREAKOUT",
        "BREAKOUT_RETEST",
        "TREND_CONTINUATION",
        "PULLBACK_RECOVERY",
        "VWAP_RECLAIM",
        "MTF_TREND_ALIGNMENT",
    )

    def __init__(self, fast=9, slow=21, adx_min=18, rvol_min=1.5,
                 cooldown_minutes=30, cutoff="15:00", timezone_name="Asia/Kolkata"):
        if fast >= slow:
            raise ValueError("fast EMA must be less than slow EMA")
        self.fast = fast
        self.slow = slow
        self.adx_min = float(adx_min)
        self.rvol_min = float(rvol_min)
        self.cooldown = timedelta(minutes=cooldown_minutes)
        self.cutoff = time.fromisoformat(cutoff)
        self.zone = ZoneInfo(timezone_name)
        self.last_signal = {}

    @staticmethod
    def _finite(value):
        try:
            result = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        return result if isfinite(result) else None

    def _one_minute_confirmed(self, one_minute_df, direction, five_minute_end):
        if one_minute_df is None or len(one_minute_df) < 2:
            return False
        stamp = one_minute_df.index[-1]
        if stamp.tzinfo is None:
            return False
        latest_end = stamp.to_pydatetime() + timedelta(minutes=1)
        # Never accept a future 1m candle as confirmation for an earlier 5m bar.
        lag_seconds = (five_minute_end - latest_end).total_seconds()
        if lag_seconds < 0 or lag_seconds > 60:
            return False
        current = one_minute_df.iloc[-1]
        prior = one_minute_df.iloc[-2]
        values = [self._finite(current.open), self._finite(current.close),
                  self._finite(prior.close), self._finite(current.high),
                  self._finite(current.low)]
        if any(value is None for value in values):
            return False
        op, close, prior_close, high, low = values
        if high <= low:
            return False
        if direction == "CALL":
            return close > op and close >= prior_close
        return close < op and close <= prior_close

    def evaluate(self, symbol, five_minute_df, one_minute_df=None):
        """Return independent signal candidates; persistence/cooldown is runtime-owned."""
        minimum = max(self.slow + 2, 30)
        if five_minute_df is None or len(five_minute_df) < minimum:
            return []
        df = five_minute_df
        if not isinstance(df.index, pd.DatetimeIndex) or df.index.tz is None:
            return []
        if df.index.has_duplicates or not df.index.is_monotonic_increasing:
            return []
        required_columns = {"open", "high", "low", "close", "volume"}
        if not required_columns.issubset(df.columns):
            return []
        candle = df.iloc[-1]
        stamp = candle.name.to_pydatetime()
        candle_end = stamp + timedelta(minutes=5)
        if candle_end.astimezone(self.zone).time().replace(tzinfo=None) > self.cutoff:
            return []

        fast = self._finite(ema(df.close, self.fast).iloc[-1])
        slow = self._finite(ema(df.close, self.slow).iloc[-1])
        current_atr = self._finite(atr(df, 14).iloc[-1])
        current_adx = self._finite(adx(df, 14).iloc[-1])
        current_rsi = self._finite(rsi(df, 14).iloc[-1])
        current_vwap = self._finite(session_vwap(df).iloc[-1])
        current_rvol = self._finite(relative_volume(df).iloc[-1])
        macd = self._finite(macd_histogram(df.close).iloc[-1])
        close = self._finite(candle.close)
        op = self._finite(candle.open)
        high = self._finite(candle.high)
        low = self._finite(candle.low)
        values = (fast, slow, current_atr, current_adx, current_rsi,
                  current_vwap, current_rvol, macd, close, op, high, low)
        if any(value is None for value in values) or current_atr <= 0 or high <= low:
            return []

        prior = df.iloc[-21:-1]
        resistance = self._finite(prior.high.max())
        support = self._finite(prior.low.min())
        retest_range = df.iloc[-22:-2]
        retest_resistance = self._finite(retest_range.high.max()) if len(retest_range) else None
        retest_support = self._finite(retest_range.low.min()) if len(retest_range) else None
        if resistance is None or support is None:
            return []
        bullish = fast > slow and close > current_vwap
        bearish = fast < slow and close < current_vwap
        if current_adx < self.adx_min:
            return []

        candidates = []
        def add(module, direction, setup, extra=None, require_one_minute=True):
            if require_one_minute and not self._one_minute_confirmed(one_minute_df, direction, candle_end):
                return
            key = (module, symbol)
            previous = self.last_signal.get(key)
            if previous is not None and candle_end - previous < self.cooldown:
                return
            # The common risk engine requires explicit structural swing fields.
            # Use the recent completed four-bar structure so the new suite's
            # candidates can produce validated underlying stops in live and replay.
            swing_window = df.iloc[-4:]
            structure_low = self._finite(swing_window.low.min())
            structure_high = self._finite(swing_window.high.max())
            if structure_low is None or structure_high is None:
                return
            metadata = {
                "atr": current_atr, "adx": current_adx, "rsi": current_rsi,
                "ema_fast": fast, "ema_slow": slow, "vwap": current_vwap,
                "rvol": current_rvol, "macd_histogram": macd,
                "support": support, "resistance": resistance,
                "structure_low": structure_low, "structure_high": structure_high,
                "confirmation_timeframe": "1m",
                "primary_timeframe": "5m",
            }
            if extra:
                metadata.update(extra)
            candidates.append(Signal.create(
                symbol, module, direction, setup, candle_end, close, metadata
            ))

        previous_close = self._finite(df.close.iloc[-2])

        # 1. Big bullish/bearish momentum: trend, VWAP, ADX, RSI, RVOL and MACD.
        if bullish and current_rvol >= self.rvol_min and macd > 0 and 52 <= current_rsi <= 75:
            add("BIG_MOMENTUM", "CALL", "BULLISH_MOMENTUM")
        elif bearish and current_rvol >= self.rvol_min and macd < 0 and 25 <= current_rsi <= 48:
            add("BIG_MOMENTUM", "PUT", "BEARISH_MOMENTUM")

        # 2. Volume-confirmed breakout/breakdown beyond the prior 20-bar range.
        if bullish and close > resistance and current_rvol >= self.rvol_min:
            add("VOLUME_BREAKOUT", "CALL", "RESISTANCE_BREAKOUT")
        elif bearish and close < support and current_rvol >= self.rvol_min:
            add("VOLUME_BREAKOUT", "PUT", "SUPPORT_BREAKDOWN")

        # 3. Retest of the prior range boundary, followed by a directional close.
        tolerance = current_atr * 0.25
        if (bullish and retest_resistance is not None and previous_close is not None
                and previous_close > retest_resistance
                and low <= retest_resistance + tolerance and close > retest_resistance):
            add("BREAKOUT_RETEST", "CALL", "RESISTANCE_RETEST", {"retest_level": retest_resistance})
        elif (bearish and retest_support is not None and previous_close is not None
                and previous_close < retest_support
                and high >= retest_support - tolerance and close < retest_support):
            add("BREAKOUT_RETEST", "PUT", "SUPPORT_RETEST", {"retest_level": retest_support})

        # 4. Trend continuation after a directional close through the prior bar.
        previous_close = self._finite(df.close.iloc[-2])
        previous_high = self._finite(df.high.iloc[-2])
        previous_low = self._finite(df.low.iloc[-2])
        if bullish and previous_close is not None and previous_high is not None and close > previous_high and close > previous_close and 50 <= current_rsi <= 72:
            add("TREND_CONTINUATION", "CALL", "BULLISH_CONTINUATION")
        elif bearish and previous_close is not None and previous_low is not None and close < previous_low and close < previous_close and 28 <= current_rsi <= 50:
            add("TREND_CONTINUATION", "PUT", "BEARISH_CONTINUATION")

        # 5. Pullback recovery/rejection around the fast EMA.
        recent = df.iloc[-4:-1]
        recent_low = self._finite(recent.low.min())
        recent_high = self._finite(recent.high.max())
        if (bullish and previous_close is not None and recent_low is not None
                and recent_low <= fast + tolerance and close > fast
                and close > previous_close):
            add("PULLBACK_RECOVERY", "CALL", "EMA_PULLBACK_RECOVERY")
        elif (bearish and previous_close is not None and recent_high is not None
                and recent_high >= fast - tolerance and close < fast
                and close < previous_close):
            add("PULLBACK_RECOVERY", "PUT", "EMA_PULLBACK_REJECTION")

        # 6. VWAP reclaim / breakdown: prior close on the opposite side.
        previous_vwap = self._finite(session_vwap(df).iloc[-2])
        if previous_vwap is not None and previous_close is not None:
            if fast > slow and previous_close <= previous_vwap and close > current_vwap:
                add("VWAP_RECLAIM", "CALL", "VWAP_RECLAIM")
            elif fast < slow and previous_close >= previous_vwap and close < current_vwap:
                add("VWAP_RECLAIM", "PUT", "VWAP_BREAKDOWN")

        # 7. Multi-timeframe trend: fully completed 15m bars only.
        bars_15m = completed_15m_bars(df, timezone_name=str(self.zone))
        if len(bars_15m) >= max(self.slow + 2, 30):
            fast_15 = self._finite(ema(bars_15m.close, self.fast).iloc[-1])
            slow_15 = self._finite(ema(bars_15m.close, self.slow).iloc[-1])
            adx_15 = self._finite(adx(bars_15m, 14).iloc[-1])
            if fast_15 is not None and slow_15 is not None and adx_15 is not None and adx_15 >= self.adx_min:
                if bullish and fast_15 > slow_15:
                    add("MTF_TREND_ALIGNMENT", "CALL", "5M_15M_BULLISH_ALIGNMENT", {
                        "ema_fast_15m": fast_15, "ema_slow_15m": slow_15, "adx_15m": adx_15,
                    })
                elif bearish and fast_15 < slow_15:
                    add("MTF_TREND_ALIGNMENT", "PUT", "5M_15M_BEARISH_ALIGNMENT", {
                        "ema_fast_15m": fast_15, "ema_slow_15m": slow_15, "adx_15m": adx_15,
                    })
        return candidates

    def mark_persisted(self, signal):
        self.last_signal[(signal.module, signal.symbol)] = signal.timestamp
