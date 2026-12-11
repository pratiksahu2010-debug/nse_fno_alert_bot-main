"""Memory-light loader for Angel's OpenAPIScripMaster.json (tens of MB).

The array is stream-decoded object by object and filtered immediately, so the
full master is never held in memory (Render Free has 512 MB). A truncated
download raises instead of returning a partial master.
"""
import codecs
import json
import logging

log = logging.getLogger(__name__)
SCRIP_URL = "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json"
INDEX_NAMES = {"NIFTY", "NIFTY 50", "BANKNIFTY", "NIFTY BANK"}
INDEX_UNDERLYINGS = {"NIFTY", "BANKNIFTY"}


def make_filter(symbols):
    names = {s.upper() for s in symbols}

    def keep(o):
        seg, itype = o.get("exch_seg"), o.get("instrumenttype", "")
        sym, name = str(o.get("symbol", "")).upper(), str(o.get("name", "")).upper()
        if seg == "NSE" and sym.endswith("-EQ") and sym[:-3] in names:
            return ("rows", o)
        if seg == "NSE" and itype == "AMXIDX" and (name in INDEX_NAMES or sym in INDEX_NAMES):
            return ("rows", o)
        if seg == "NFO" and itype == "FUTIDX" and name in INDEX_UNDERLYINGS:
            return ("rows", o)
        if seg == "NFO" and itype in ("OPTSTK", "OPTIDX") and name in (names | INDEX_UNDERLYINGS):
            return ("opts", (name, o.get("expiry"), o.get("strike"), sym, str(o.get("token")), o.get("lotsize")))
        return None
    return keep


_CACHE = {}
CACHE_TTL = 900


async def load_scrip_master(http, symbols, url=SCRIP_URL):
    import time
    ck = (url, frozenset(s.upper() for s in symbols))
    hit = _CACHE.get("v")
    if hit and hit[0] == ck and time.monotonic() - hit[1] < CACHE_TTL:
        return hit[2]
    keep = make_filter(symbols)
    async with http.stream("GET", url) as resp:
        resp.raise_for_status()
        out = await decode_stream(resp.aiter_bytes(262144), keep)
    _CACHE["v"] = (ck, time.monotonic(), out)
    log.info("Angel scrip master loaded: rows=%d option_contracts=%d", len(out["rows"]), len(out["opts"]))
    return out


async def decode_stream(agen, keep):
    """Incrementally decode a JSON array from an async iterator of byte chunks."""
    dec, utf = json.JSONDecoder(), codecs.getincrementaldecoder("utf-8")()
    buf, started, finished = "", False, False
    out = {"rows": [], "opts": []}
    async for chunk in agen:
        buf += utf.decode(chunk)
        i = 0
        if not started:
            j = buf.find("[")
            if j < 0:
                buf = ""
                continue
            started, i = True, j + 1
        while True:
            while i < len(buf) and buf[i] in " \r\n\t,":
                i += 1
            if i >= len(buf):
                break
            if buf[i] == "]":
                finished = True
                break
            try:
                obj, end = dec.raw_decode(buf, i)
            except ValueError:
                break
            i = end
            if isinstance(obj, dict):
                hit = keep(obj)
                if hit:
                    out[hit[0]].append(hit[1])
        buf = buf[i:]
        if finished:
            break
    if not finished:
        raise RuntimeError("Angel scrip master download was truncated or malformed")
    return out
