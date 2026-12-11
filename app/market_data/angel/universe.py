"""Build the frozen F&O universe snapshot from Angel's scrip master.

Same schema/validation as the Upstox snapshot; instrument keys are Angel-native
(`NSE_EQ|<token>`, `NSE_INDEX|<token>`). The reviewed symbol file remains the
only eligibility authority.
"""
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from .scrip_master import INDEX_NAMES


def _index_label(row):
    n = str(row.get("name", "")).upper(); s = str(row.get("symbol", "")).upper()
    for v in (n, s):
        if v in ("NIFTY", "NIFTY 50"):
            return "NIFTY"
        if v in ("BANKNIFTY", "NIFTY BANK"):
            return "BANKNIFTY"
    return None


def build_universe(rows, eligible_symbols, output):
    eligible = {s.strip().upper() for s in eligible_symbols if s.strip()}
    if not eligible:
        raise ValueError("A reviewed F&O eligible-symbol list is required")
    eq, idx = {}, {}
    for r in rows:
        if r.get("exch_seg") != "NSE":
            continue
        sym = str(r.get("symbol", "")).upper()
        if sym.endswith("-EQ") and sym[:-3] in eligible:
            eq.setdefault(sym[:-3], []).append(r)
        elif r.get("instrumenttype") == "AMXIDX" and _index_label(r):
            idx.setdefault(_index_label(r), {})[r["token"]] = r
    chosen, problems = [], []
    for sym in sorted(eligible):
        hits = eq.get(sym, [])
        if len(hits) != 1:
            problems.append(f"{sym}({len(hits)})"); continue
        h = hits[0]
        lot = h.get("lotsize")
        chosen.append({"instrument_key": f"NSE_EQ|{h['token']}", "symbol": sym, "name": h.get("name", sym),
                       "segment": "NSE_EQ", "instrument_type": "EQ", "lot_size": None,
                       "exchange_token": h["token"]})
    for label in ("NIFTY", "BANKNIFTY"):
        hits = list(idx.get(label, {}).values())
        if len(hits) != 1:
            problems.append(f"{label}({len(hits)})"); continue
        h = hits[0]
        chosen.append({"instrument_key": f"NSE_INDEX|{h['token']}", "symbol": label, "name": h.get("name", label),
                       "segment": "NSE_INDEX", "instrument_type": "INDEX", "lot_size": None,
                       "exchange_token": h["token"]})
    if problems:
        raise ValueError(f"Angel scrip master did not resolve {len(problems)} reviewed instruments: "
                         + ", ".join(problems[:20]))
    stocks = [x for x in chosen if x["segment"] == "NSE_EQ"]
    digest = hashlib.sha256(json.dumps(chosen, sort_keys=True).encode()).hexdigest()[:16]
    doc = {"version": f"NSE_FNO_{len(stocks)}_ANGEL_{digest}",
           "refreshed_at": datetime.now(timezone.utc).isoformat(),
           "source": "Angel One OpenAPIScripMaster + reviewed NSE F&O eligible list",
           "count": len(chosen), "stock_count": len(stocks), "instruments": chosen}
    Path(output).parent.mkdir(parents=True, exist_ok=True)
    Path(output).write_text(json.dumps(doc, indent=2))
    return doc


async def refresh_fno_universe_angel(eligible_file, output_file):
    """Download the Angel scrip master (filtered stream) and write the validated snapshot."""
    import httpx
    from .scrip_master import load_scrip_master
    path = Path(eligible_file)
    if not path.is_file():
        raise FileNotFoundError(f"Reviewed F&O eligible-symbol file not found: {path}")
    eligible = [l.strip().upper() for l in path.read_text(encoding="utf-8").splitlines()
                if l.strip() and not l.lstrip().startswith("#")]
    if len(eligible) != len(set(eligible)):
        raise ValueError("Reviewed F&O eligible-symbol file contains duplicate symbols")
    if len(eligible) != 218:
        raise ValueError(f"Expected 218 reviewed stock symbols; found {len(eligible)}")
    async with httpx.AsyncClient(timeout=60, follow_redirects=True) as http:
        data = await load_scrip_master(http, eligible)
    return build_universe(data["rows"], eligible, output_file)
