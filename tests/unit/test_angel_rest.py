import asyncio
import json
from datetime import datetime

from app.market_data.angel.client import AngelApiError, AngelClient
from app.market_data.angel.instrument_map import AngelInstrumentMap
from app.market_data.angel.packet_parser import IST
from app.market_data.angel.scrip_master import decode_stream, make_filter
from app.market_data.angel.universe import build_universe
from app.market_data.options import resolve_nearest_option

MASTER = [
    {"token": "2885", "symbol": "RELIANCE-EQ", "name": "RELIANCE", "exch_seg": "NSE", "instrumenttype": ""},
    {"token": "1", "symbol": "JUNK-EQ", "name": "JUNK", "exch_seg": "NSE", "instrumenttype": ""},
    {"token": "99926000", "symbol": "Nifty 50", "name": "NIFTY", "exch_seg": "NSE", "instrumenttype": "AMXIDX"},
    {"token": "99926009", "symbol": "Nifty Bank", "name": "BANKNIFTY", "exch_seg": "NSE", "instrumenttype": "AMXIDX"},
    {"token": "51714", "symbol": "NIFTY29DEC26FUT", "name": "NIFTY", "exch_seg": "NFO", "instrumenttype": "FUTIDX", "expiry": "29DEC2026"},
    {"token": "51715", "symbol": "BANKNIFTY29DEC26FUT", "name": "BANKNIFTY", "exch_seg": "NFO", "instrumenttype": "FUTIDX", "expiry": "29DEC2026"},
] + [{"token": str(900 + i), "symbol": f"RELIANCE29DEC26{s}{'CE' if c else 'PE'}", "name": "RELIANCE",
      "exch_seg": "NFO", "instrumenttype": "OPTSTK", "expiry": "29DEC2026", "strike": f"{s}00.000000", "lotsize": "250"}
     for i, (s, c) in enumerate([(st, c) for st in (1230, 1240, 1250) for c in (True, False)])]


async def _chunks(data, size=97):
    for i in range(0, len(data), size):
        yield data[i:i + size]


def test_stream_decode_filters_and_detects_truncation():
    raw = json.dumps(MASTER).encode()
    out = asyncio.run(decode_stream(_chunks(raw), make_filter(["RELIANCE"])))
    assert len(out["rows"]) == 5 and len(out["opts"]) == 6  # JUNK dropped
    try:
        asyncio.run(decode_stream(_chunks(raw[:-40]), make_filter(["RELIANCE"])))
    except RuntimeError:
        pass
    else:
        raise AssertionError("truncated master accepted")


def test_universe_snapshot(tmp_path=None):
    import tempfile, os
    out = os.path.join(tempfile.mkdtemp(), "u.json")
    doc = build_universe(MASTER, ["RELIANCE"], out)
    assert doc["stock_count"] == 1 and doc["count"] == 3
    assert {r["symbol"] for r in doc["instruments"]} == {"RELIANCE", "NIFTY", "BANKNIFTY"}
    try:
        build_universe(MASTER, ["RELIANCE", "MISSING"], out)
    except ValueError:
        pass
    else:
        raise AssertionError("missing symbol must fail closed")


class Resp:
    def __init__(self, status, payload, headers=None): self.status_code, self._p, self.content, self.headers = status, payload, b"x", headers or {}
    def json(self): return self._p


class FakeHttp:
    def __init__(self, replies): self.replies, self.calls = list(replies), []
    async def post(self, path, json=None, headers=None):
        self.calls.append((path, json)); return self.replies.pop(0)


class FakeSession:
    jwt = "j"
    def __init__(self, http): self.http, self.invalidated = http, 0
    async def client(self): return self.http
    async def ensure(self): return self
    def invalidate(self): self.invalidated += 1
    def _headers(self): return {}


def make_client(replies):
    http = FakeHttp(replies)
    sleeps = []
    async def sleep(x): sleeps.append(x)
    c = AngelClient(FakeSession(http), sleep=sleep)
    imap = AngelInstrumentMap(); imap.add("NSE_EQ|2885", 1, "2885"); imap.add("NSE_FO|51714", 2, "51714")
    opts = [(n, e, s, sym, t, l) for (n, e, s, sym, t, l) in
            [(o["name"], o["expiry"], o["strike"], o["symbol"], o["token"], o["lotsize"]) for o in MASTER if "strike" in o]]
    c.configure(imap, [{"instrument_key": "NSE_EQ|2885", "symbol": "RELIANCE"}], opts)
    return c, http, sleeps


def test_candles_upstox_shape_chunking_and_rate_limit_retry():
    rows = [["2026-12-10T09:15:00+05:30", 1, 2, 1, 2, 10]]
    c, http, sleeps = make_client([Resp(403, {"message": "Access denied because of exceeding access rate"}),
                                   Resp(200, {"status": True, "data": rows}),
                                   Resp(200, {"status": True, "data": rows})])
    out = asyncio.run(c.historical_candles("NSE_EQ|2885", "minutes", 1, "2026-12-10", "2026-11-01"))
    assert out["data"]["candles"] == rows * 2 and c.rate_limit_retries == 1 and sleeps  # 40 days of 1m -> 2 chunks
    assert http.calls[0][1]["exchange"] == "NSE" and http.calls[0][1]["interval"] == "ONE_MINUTE"
    # parses with the existing validator
    from app.market_data.gap_repair import parse_upstox_candles
    parsed = parse_upstox_candles("k", rows, 5, now=datetime(2026, 12, 11, tzinfo=IST))
    assert len(parsed) == 1


def test_auth_error_relogs_once_then_fails():
    c, http, _ = make_client([Resp(401, {"errorcode": "AG8002"}), Resp(401, {"errorcode": "AG8002"})])
    try:
        asyncio.run(c.historical_candles("NSE_EQ|2885", "minutes", 5, "2026-12-10", "2026-12-10"))
    except AngelApiError:
        assert c.session.invalidated == 1
    else:
        raise AssertionError("expected failure")


def test_option_chain_feeds_existing_resolver():
    depth = lambda b, a: {"buy": [{"price": b, "quantity": 5}], "sell": [{"price": a, "quantity": 5}]}
    fetched = [{"symbolToken": str(900 + i), "ltp": 10.0, "tradeVolume": 5000, "opnInterest": 90000,
                "depth": depth(9.95, 10.05)} for i in range(6)]
    c, http, _ = make_client([Resp(200, {"status": True, "data": {"fetched": fetched}})])
    c.spot_lookup = lambda key: 1241.0
    chain = asyncio.run(c.option_chain("NSE_EQ|2885", "2026-12-29"))
    assert [r["strike_price"] for r in chain["data"]] == [1230.0, 1240.0, 1250.0]
    res = resolve_nearest_option(chain, "CALL", 1241.0, "2026-12-29", max_spread_pct=1.5, min_volume=0, min_open_interest=0)
    assert res["status"] == "AVAILABLE" and res["option_type"] == "CE"
    contracts = asyncio.run(c.option_contracts("NSE_EQ|2885"))["data"]
    assert len(contracts) == 6 and contracts[0]["lot_size"] == 250



def test_transient_5xx_retries_and_honors_retry_after():
    c, http, sleeps = make_client([
        Resp(503, {"message": "temporarily unavailable"}, {"Retry-After": "2"}),
        Resp(200, {"status": True, "data": []}),
    ])
    out = asyncio.run(c._post("candle", "/historical", {"interval": "FIVE_MINUTE"}))
    assert out["status"] is True
    assert len(http.calls) == 2
    assert 1.8 <= sleeps[0] <= 2.2


def test_forbidden_non_rate_limit_fails_without_retry():
    c, http, _ = make_client([Resp(403, {"errorcode": "NO_ACCESS", "message": "permission denied"})])
    try:
        asyncio.run(c._post("candle", "/historical", {}))
    except AngelApiError as exc:
        assert "http=403" in str(exc) and "NO_ACCESS" in str(exc)
    else:
        raise AssertionError("permission errors must not be treated as rate limits")
    assert len(http.calls) == 1


def test_rate_limit_403_retries_and_keeps_status_visible():
    c, http, sleeps = make_client([
        Resp(403, {"message": "Access rate exceeded"}),
        Resp(200, {"status": True, "data": []}),
    ])
    asyncio.run(c._post("candle", "/historical", {}))
    assert len(http.calls) == 2
    assert c.rate_limit_retries == 1 and sleeps
