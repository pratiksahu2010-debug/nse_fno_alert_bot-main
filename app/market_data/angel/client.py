"""Angel One REST adapter exposing the subset of the UpstoxClient surface that
LiveRuntime uses (historical/intraday candles, option contracts/chain), returning
Upstox-shaped payloads so runtime, gap-repair parsing and option selection are
unchanged. Rate-limited with bounded retry; never places orders.
"""
import asyncio
import logging
import random
import time
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from .login import BASE, AngelAuthError
from .packet_parser import IST

log = logging.getLogger(__name__)
CANDLE_PATH = "/rest/secure/angelbroking/historical/v1/getCandleData"
QUOTE_PATH = "/rest/secure/angelbroking/market/v1/quote"
INTERVALS = {1: "ONE_MINUTE", 5: "FIVE_MINUTE"}
MAX_DAYS = {1: 25, 5: 90}  # conservative vs documented per-request windows
EXCH_NAME = {1: "NSE", 2: "NFO"}
AUTH_CODES = {"AG8001", "AG8002", "AG8003", "AB8050", "AB8051"}


class AngelApiError(RuntimeError):
    pass


def _expiry(text):
    return datetime.strptime(str(text).title(), "%d%b%Y").date()


class AngelClient:
    def __init__(self, session, candle_interval=0.9, quote_interval=1.1, clock=time.monotonic, sleep=asyncio.sleep):
        self.session = session
        self.intervals = {"candle": candle_interval, "quote": quote_interval}
        self._last = {}
        self._locks = {"candle": asyncio.Lock(), "quote": asyncio.Lock()}
        self._clock, self._sleep = clock, sleep
        self.imap = None
        self.symbol_by_key = {}
        self.options = {}          # underlying name -> list of option tuples
        self.spot_lookup = None    # callable(instrument_key) -> price | None
        self.requests = self.rate_limit_retries = 0

    def configure(self, imap, instruments, option_tuples):
        self.imap = imap
        self.symbol_by_key = {r["instrument_key"]: r["symbol"].upper() for r in instruments}
        self.options = {}
        for t in option_tuples:
            self.options.setdefault(t[0], []).append(t)

    async def close(self):
        http = getattr(self.session, "_http", None)
        if http is not None:
            await http.aclose()

    async def _throttle(self, kind):
        async with self._locks[kind]:
            wait = self.intervals[kind] - (self._clock() - self._last.get(kind, -1e9))
            if wait > 0:
                await self._sleep(wait)
            self._last[kind] = self._clock()

    async def _post(self, kind, path, body):
        """POST to Angel with bounded, observable retries and broker-aware pacing."""
        import httpx

        http = await self.session.client()
        relogged = False
        last_failure = "no response"
        for attempt in range(5):
            await self.session.ensure()
            await self._throttle(kind)
            hdrs = {"Authorization": f"Bearer {self.session.jwt}", **self.session._headers()}
            self.requests += 1
            try:
                resp = await http.post(path, json=body, headers=hdrs)
            except httpx.TransportError as exc:
                last_failure = f"transport={type(exc).__name__}"
                if attempt == 4:
                    break
                delay = min(12.0, 1.5 * (2 ** attempt))
                await self._sleep(delay * random.uniform(0.85, 1.15))
                continue

            try:
                payload = resp.json()
            except (ValueError, TypeError):
                payload = {}
            code = str(payload.get("errorcode", "")) if isinstance(payload, dict) else ""
            msg = str(payload.get("message", "")) if isinstance(payload, dict) else ""
            status = int(resp.status_code)
            if status == 200 and isinstance(payload, dict) and payload.get("status"):
                return payload

            if (code in AUTH_CODES or status == 401) and not relogged:
                relogged = True
                self.session.invalidate()
                last_failure = f"http={status} code={code or 'none'}"
                continue

            rate_limited = (
                status == 429
                or code == "AB1004"
                or "access rate" in msg.lower()
                or "too many request" in msg.lower()
            )
            transient = status in (408, 425, 500, 502, 503, 504)
            if rate_limited or transient:
                self.rate_limit_retries += int(rate_limited)
                last_failure = f"http={status} code={code or 'none'}"
                if attempt == 4:
                    break
                retry_after = None
                try:
                    retry_after = float(resp.headers.get("Retry-After"))
                except (AttributeError, TypeError, ValueError):
                    pass
                delay = retry_after if retry_after is not None else min(12.0, 1.5 * (2 ** attempt))
                await self._sleep(max(0.25, delay) * random.uniform(0.9, 1.1))
                continue

            # 403 is retried only when Angel explicitly identifies a rate limit;
            # ordinary permission failures should fail immediately and visibly.
            raise AngelApiError(
                f"{path} failed: http={status} code={code or 'none'} "
                f"message={msg[:100]}"
            )

        raise AngelApiError(f"{path}: retry budget exhausted ({last_failure})")

    def _target(self, key):
        pair = self.imap.by_key.get(key) if self.imap else None
        if pair is None:
            raise AngelApiError("instrument not mapped to Angel token")
        return EXCH_NAME[pair[0]], pair[1]

    async def _candles(self, key, interval, start, end):
        exch, token = self._target(key)
        rows, cur = [], start
        span = timedelta(days=MAX_DAYS[interval])
        while cur < end:
            nxt = min(end, cur + span)
            payload = await self._post("candle", CANDLE_PATH, {
                "exchange": exch, "symboltoken": token, "interval": INTERVALS[interval],
                "fromdate": cur.strftime("%Y-%m-%d %H:%M"), "todate": nxt.strftime("%Y-%m-%d %H:%M")})
            data = payload.get("data")
            if not isinstance(data, list):
                raise AngelApiError("candle response missing data list")
            rows.extend(data)
            cur = nxt
        return {"status": "success", "data": {"candles": rows}}

    async def intraday_candles(self, key, unit="minutes", interval=1):
        now = datetime.now(IST)
        start = now.replace(hour=9, minute=15, second=0, microsecond=0)
        if now <= start:
            return {"status": "success", "data": {"candles": []}}
        return await self._candles(key, interval, start, now.replace(second=0, microsecond=0))

    async def historical_candles(self, key, unit="minutes", interval=1, to_date=None, from_date=None):
        if not to_date:
            raise ValueError("to_date required")
        end = datetime.combine(date.fromisoformat(to_date), datetime.min.time(), IST).replace(hour=15, minute=30)
        start = datetime.combine(date.fromisoformat(from_date or to_date), datetime.min.time(), IST).replace(hour=9, minute=15)
        return await self._candles(key, interval, start, end)

    # ---- option context (informational; never orders) ----
    async def option_contracts(self, underlying_key, expiry_date=None):
        name = self.symbol_by_key.get(underlying_key)
        if not name:
            raise AngelApiError("unknown underlying")
        today, out = datetime.now(IST).date(), []
        for _, exp, strike, sym, token, lot in self.options.get(name, []):
            try:
                e = _expiry(exp)
                k = float(strike) / 100.0
            except (ValueError, TypeError):
                continue
            if e < today or k <= 0 or not sym.endswith(("CE", "PE")):
                continue
            out.append({"expiry": e.isoformat(), "instrument_key": f"NFO|{token}", "trading_symbol": sym,
                        "lot_size": int(float(lot)) if lot else None, "strike_price": k,
                        "instrument_type": sym[-2:]})
        return {"status": "success", "data": out}

    async def option_chain(self, underlying_key, expiry_date, window=5):
        if self.spot_lookup is None:
            raise AngelApiError("spot lookup not configured")
        spot = self.spot_lookup(underlying_key)
        if not spot or spot <= 0:
            raise AngelApiError("underlying spot unavailable")
        contracts = (await self.option_contracts(underlying_key))["data"]
        same = [c for c in contracts if c["expiry"] == str(expiry_date)[:10]]
        strikes = sorted({c["strike_price"] for c in same})
        if not strikes:
            raise AngelApiError("no strikes for expiry")
        near = sorted(strikes, key=lambda s: abs(s - spot))[: window * 2 + 1]
        pick = [c for c in same if c["strike_price"] in set(near)]
        tokens = [c["instrument_key"].split("|", 1)[1] for c in pick][:50]
        payload = await self._post("quote", QUOTE_PATH, {"mode": "FULL", "exchangeTokens": {"NFO": tokens}})
        fetched = {str(q.get("symbolToken")): q for q in (payload.get("data") or {}).get("fetched", [])}
        rows = {}
        for c in pick:
            q = fetched.get(c["instrument_key"].split("|", 1)[1])
            if not q:
                continue
            depth = q.get("depth") or {}
            buy, sell = (depth.get("buy") or [{}])[0], (depth.get("sell") or [{}])[0]
            side = {"instrument_key": c["instrument_key"], "trading_symbol": c["trading_symbol"],
                    "market_data": {"ltp": q.get("ltp"), "bid_price": buy.get("price"), "ask_price": sell.get("price"),
                                    "volume": q.get("tradeVolume"), "oi": q.get("opnInterest")}}
            row = rows.setdefault(c["strike_price"], {"strike_price": c["strike_price"]})
            row["call_options" if c["instrument_type"] == "CE" else "put_options"] = side
        return {"status": "success", "data": [rows[k] for k in sorted(rows)]}
