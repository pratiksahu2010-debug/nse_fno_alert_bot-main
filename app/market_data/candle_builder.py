from collections import OrderedDict
from datetime import datetime, timedelta
from math import isfinite

from .models import Tick, Candle


class CandleBuilder:
    """IST/epoch-aligned time bars with bounded closed-bar retention.

    Out-of-order ticks are accepted while a bar is open. Once an instrument's
    bar has closed, its watermark prevents that bar (or any older bar) from
    being reopened even after its candle is evicted from the bounded cache.
    """

    def __init__(self, minutes=1, max_closed_candles=10000):
        if minutes not in (1, 5):
            raise ValueError("only 1m and 5m bars are supported")
        if max_closed_candles < 1:
            raise ValueError("max_closed_candles must be positive")
        self.minutes = minutes
        self.delta = timedelta(minutes=minutes)
        self.max_closed_candles = max_closed_candles
        self.current = {}
        self.seen = {}
        self.closed = OrderedDict()
        self.closed_watermark = {}
        self.last_cum = {}
        self.last_cum_timestamp = {}
        self.ignore_through = None

    def _floor(self, dt):
        epoch = int(dt.timestamp())
        width = self.minutes * 60
        return __import__("datetime").datetime.fromtimestamp(
            epoch - epoch % width, tz=dt.tzinfo
        )

    def reset_after_reconnect(self, now):
        """Discard partial bars and volume baselines after a feed interruption.

        The current interval is intentionally skipped: ticks received after a
        reconnect cannot reconstruct its missing trades, so emitting that bar
        would create misleading OHLCV and RVOL values.
        """
        if not isinstance(now, datetime) or now.tzinfo is None:
            raise ValueError("reconnect time must be timezone-aware")
        self.current.clear()
        self.seen.clear()
        self.last_cum.clear()
        self.last_cum_timestamp.clear()
        self.ignore_through = self._floor(now)

    def seed_cumulative_volume(self, tick: Tick):
        """Seed the daily volume counter from an initial snapshot without adding OHLCV."""
        if not isinstance(tick.timestamp, datetime) or tick.timestamp.tzinfo is None:
            return False
        try:
            value = float(tick.cumulative_volume)
            if not isfinite(value) or value < 0:
                return False
        except (TypeError, ValueError, OverflowError):
            return False
        previous_at = self.last_cum_timestamp.get(tick.instrument_key)
        if previous_at is None or tick.timestamp >= previous_at:
            self.last_cum[tick.instrument_key] = value
            self.last_cum_timestamp[tick.instrument_key] = tick.timestamp
            return True
        return False

    def add(self, t: Tick):
        # Upstox MarketFullFeed.vtt is the preferred daily cumulative traded
        # volume counter. LTPC.ltq is only the last trade quantity; using LTQ
        # as candle volume misses trades between feed updates. Use LTQ only
        # when the selected feed mode does not expose a cumulative counter.
        if not isinstance(t.timestamp, datetime) or t.timestamp.tzinfo is None:
            return []
        try:
            price = float(t.price)
            if not isfinite(price) or price <= 0:
                return []
            if t.last_qty is not None:
                last_qty = float(t.last_qty)
                if not isfinite(last_qty) or last_qty < 0:
                    return []
            else:
                last_qty = None
            if t.cumulative_volume is not None:
                cumulative = float(t.cumulative_volume)
                if not isfinite(cumulative) or cumulative < 0:
                    return []
            else:
                cumulative = None
        except (TypeError, ValueError, OverflowError):
            return []

        start = self._floor(t.timestamp)
        ident = (t.instrument_key, start)
        if self.ignore_through is not None and start <= self.ignore_through:
            return []
        watermark = self.closed_watermark.get(t.instrument_key)
        if ident in self.closed or (watermark is not None and start <= watermark):
            return []
        dedup = (t.timestamp, price, cumulative, last_qty)
        bar_seen = self.seen.setdefault(ident, set())
        if dedup in bar_seen:
            return []
        bar_seen.add(dedup)

        if cumulative is not None:
            previous = self.last_cum.get(t.instrument_key)
            previous_at = self.last_cum_timestamp.get(t.instrument_key)
            if previous is None:
                volume = 0.0  # no safe baseline unless initial snapshot seeded it
                self.last_cum[t.instrument_key] = cumulative
                self.last_cum_timestamp[t.instrument_key] = t.timestamp
            elif previous_at is not None and t.timestamp < previous_at:
                # A delayed packet must not rewind the cumulative-volume
                # baseline and inflate the next in-order delta.
                volume = 0.0
            elif t.timestamp.date() != previous_at.date() if previous_at else False:
                # Daily exchange counters reset between trading sessions.
                volume = 0.0
                self.last_cum[t.instrument_key] = cumulative
                self.last_cum_timestamp[t.instrument_key] = t.timestamp
            elif cumulative >= previous:
                volume = cumulative - previous
                self.last_cum[t.instrument_key] = cumulative
                self.last_cum_timestamp[t.instrument_key] = t.timestamp
            else:
                # Same-session counter regression is ambiguous; do not
                # manufacture volume or move the trusted baseline backwards.
                volume = 0.0
        else:
            volume = last_qty if last_qty is not None else 0.0

        bucket = self.current.setdefault(ident, [])
        bucket.append((t.timestamp, price, volume))
        return []

    def flush_before(self, now):
        out = []
        for ident, ticks in list(self.current.items()):
            start = ident[1]
            end = start + self.delta
            if end > now:
                continue
            ticks.sort(key=lambda x: x[0])
            prices = [x[1] for x in ticks]
            candle = Candle(
                ident[0],
                start,
                end,
                prices[0],
                max(prices),
                min(prices),
                prices[-1],
                sum(x[2] for x in ticks),
            )
            out.append(candle)
            self.closed[ident] = candle
            previous = self.closed_watermark.get(ident[0])
            if previous is None or start > previous:
                self.closed_watermark[ident[0]] = start
            del self.current[ident]
            self.seen.pop(ident, None)
        out.sort(key=lambda x: (x.end, x.instrument_key))
        while len(self.closed) > self.max_closed_candles:
            self.closed.popitem(last=False)
        return out
