from dataclasses import dataclass
from datetime import time, timezone
from zoneinfo import ZoneInfo


def session_expiry_reason(signal_timestamp, candle_end, timezone_name="Asia/Kolkata"):
    """Classify whether an intraday signal reached close or belongs to an earlier session."""
    zone = ZoneInfo(timezone_name)
    signal_time = signal_timestamp
    candle_time = candle_end
    if signal_time.tzinfo is None:
        signal_time = signal_time.replace(tzinfo=timezone.utc)
    if candle_time.tzinfo is None:
        candle_time = candle_time.replace(tzinfo=timezone.utc)
    signal_local = signal_time.astimezone(zone)
    candle_local = candle_time.astimezone(zone)
    if candle_local.date() > signal_local.date():
        return "PREVIOUS_SESSION"
    if (
        candle_local.date() == signal_local.date()
        and candle_local.time().replace(tzinfo=None) >= time(15, 30)
    ):
        return "SESSION_CLOSE"
    return None

@dataclass
class TradeState:
    """Underlying-price lifecycle. Stops only ratchet toward profit; never widen risk."""
    status: str = "ENTRY_ACTIVE"
    tp1_hit: bool = False
    stop: float = 0.0
    entry: float = 0.0
    direction: str = "CALL"
    original_stop: float | None = None

    def __post_init__(self):
        if self.direction not in {"CALL", "PUT"}:
            raise ValueError("direction must be CALL or PUT")
        if self.original_stop is None:
            self.original_stop = self.stop
        if self.direction == "CALL" and not self.original_stop < self.entry:
            raise ValueError("CALL stop must be below entry")
        if self.direction == "PUT" and not self.original_stop > self.entry:
            raise ValueError("PUT stop must be above entry")

    def on_candle(self, high, low, tp1, tp2, swing=None):
        events = []
        if self.status in {"CLOSED", "INVALIDATED", "EXPIRED"}:
            return events
        # Stop has priority whenever OHLC cannot establish intrabar ordering.
        stopped = low <= self.stop if self.direction == "CALL" else high >= self.stop
        if stopped:
            self.status = "CLOSED"
            events.append("TRAILING_SL_HIT" if self.tp1_hit else "SL_HIT")
            return events
        if not self.tp1_hit:
            hit = high >= tp1 if self.direction == "CALL" else low <= tp1
            if hit:
                self.tp1_hit = True
                self.stop = self.entry
                self.status = "BREAKEVEN_ACTIVE"
                events.append("TP1_HIT")
                # Do not infer TP2 in the same OHLC bar: intrabar sequence is unknown.
                return events
        if self.tp1_hit:
            if swing is not None:
                if self.direction == "CALL":
                    self.stop = max(self.stop, self.entry, float(swing))
                else:
                    self.stop = min(self.stop, self.entry, float(swing))
            hit2 = high >= tp2 if self.direction == "CALL" else low <= tp2
            if hit2:
                self.status = "CLOSED"
                events.append("TP2_HIT")
            else:
                self.status = "TRAILING_ACTIVE"
        return events



def momentum_chandelier_stop(direction, highs, lows, atr_value, multiple=2.0):
    """Return a directional Chandelier stop from completed bars since entry."""
    from math import isfinite

    if direction not in {"CALL", "PUT"}:
        raise ValueError("direction must be CALL or PUT")
    try:
        atr = float(atr_value)
        factor = float(multiple)
        high_values = [float(value) for value in highs]
        low_values = [float(value) for value in lows]
    except (TypeError, ValueError, OverflowError):
        return None
    if (
        not high_values or not low_values
        or not isfinite(atr) or atr <= 0
        or not isfinite(factor) or factor <= 0
        or not all(isfinite(value) for value in high_values + low_values)
    ):
        return None
    if direction == "CALL":
        return max(high_values) - factor * atr
    return min(low_values) + factor * atr


def momentum_exit_reason(
    direction, closes, ema9, relative_volumes, weak_bars=2, weak_rvol=1.0
):
    """Return a directional momentum exit override, or None.

    EMA9 close exits take priority. Volume-fade exits require consecutive
    weakening closes and low RVOL on every matching completed bar.
    """
    from math import isfinite

    if direction not in {"CALL", "PUT"}:
        raise ValueError("direction must be CALL or PUT")
    if not closes or ema9 is None:
        return None
    try:
        last_close = float(closes[-1])
        ema_value = float(ema9)
    except (TypeError, ValueError, OverflowError):
        return None
    if not isfinite(last_close) or not isfinite(ema_value):
        return None
    if (direction == "CALL" and last_close < ema_value) or (
        direction == "PUT" and last_close > ema_value
    ):
        return "EMA9_CLOSE_EXIT"
    count = max(1, int(weak_bars))
    if len(closes) < count + 1 or len(relative_volumes) < count:
        return None
    try:
        recent_closes = [float(value) for value in closes[-(count + 1):]]
        recent_rvol = [float(value) for value in relative_volumes[-count:]]
        threshold = float(weak_rvol)
    except (TypeError, ValueError, OverflowError):
        return None
    if not all(isfinite(value) for value in recent_closes + recent_rvol + [threshold]):
        return None
    if direction == "CALL":
        weakening = all(
            left > right for left, right in zip(recent_closes, recent_closes[1:])
        )
    else:
        weakening = all(
            left < right for left, right in zip(recent_closes, recent_closes[1:])
        )
    fading_volume = all(value < threshold for value in recent_rvol)
    return "RVOL_MOMENTUM_FADE_EXIT" if weakening and fading_volume else None


def advance_momentum_explosion_trade(state, direction, candle, active_candles, timezone_name="Asia/Kolkata"):
    """Apply the specified Momentum Explosion underlying-price exit rules.

    T1 is a 50% partial update; the remaining position stays active with its
    stop moved to entry and a direction-specific ATR trail.
    """
    from math import isfinite

    if direction not in {"CALL", "PUT"}:
        raise ValueError("direction must be CALL or PUT")
    entry = float(state["entry"])
    atr_value = float(state["atr"])
    box_high = float(state["box_high"])
    box_low = float(state["box_low"])
    stop = float(state.get("trail_sl", state["original_sl"]))
    if not all(isfinite(value) for value in (entry, atr_value, box_high, box_low, stop)) or atr_value <= 0:
        raise ValueError("invalid Momentum Explosion trade state")
    if state.get("state") in {"CLOSED", "INVALIDATED", "EXPIRED"}:
        return []
    high, low, close = float(candle.high), float(candle.low), float(candle.close)
    stamp = candle.end
    local = stamp.astimezone(ZoneInfo(timezone_name))
    events = []
    is_call = direction == "CALL"
    target = entry + (1.5 if is_call else -1.3) * atr_value
    stop_hit = low <= stop if is_call else high >= stop
    if stop_hit:
        state.update({"state": "CLOSED", "trail_sl": stop, "exit_price": stop})
        return ["TRAILING_SL_HIT" if state.get("tp1_hit") else "SL_HIT"]

    bars = list(active_candles or [])
    if not state.get("tp1_hit"):
        target_hit = high >= target if is_call else low <= target
        if target_hit:
            state.update({
                "tp1_hit": True,
                "partial_exit_pct": 50,
                "trail_sl": entry,
                "state": "BREAKEVEN_ACTIVE",
            })
            return ["T1_PARTIAL"]
    else:
        if bars:
            if is_call:
                trail = max(float(item.high) for item in bars) - atr_value
                stop = max(stop, entry, trail)
            else:
                trail = min(float(item.low) for item in bars) + 0.8 * atr_value
                stop = min(stop, entry, trail)
            state["trail_sl"] = stop
            state["state"] = "TRAILING_ACTIVE"

    favorable = (
        max((float(item.high) for item in bars), default=entry) - entry
        if is_call else
        entry - min((float(item.low) for item in bars), default=entry)
    )
    if len(bars) >= (3 if is_call else 2) and favorable < 0.5 * atr_value:
        state.update({"state": "CLOSED", "exit_price": close})
        events.append("TIME_STOP")
    elif (is_call and close <= box_high) or (not is_call and close >= box_low):
        state.update({"state": "CLOSED", "exit_price": close})
        events.append("BOX_REENTRY_EXIT")
    elif local.time().replace(tzinfo=None) >= time(15, 15):
        state.update({"state": "CLOSED", "exit_price": close})
        events.append("SESSION_FORCE_EXIT")
    return events


def completed_candles_after_entry(candles, entry_timestamp):
    """Keep only complete bars that start at or after the actual entry time."""
    from datetime import timezone
    if entry_timestamp.tzinfo is None:
        entry_timestamp = entry_timestamp.replace(tzinfo=timezone.utc)
    result = []
    for candle in candles:
        start = candle.start
        if start.tzinfo is None:
            start = start.replace(tzinfo=timezone.utc)
        if start >= entry_timestamp:
            result.append(candle)
    return result
