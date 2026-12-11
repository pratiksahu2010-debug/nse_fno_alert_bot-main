"""Map the existing universe (Upstox instrument keys) to Angel One tokens.

The strategy/runtime layer keys everything by the existing instrument_key, so
the Angel feed translates (exchange_type, token) back to that key and emits the
unchanged Tick model. Resolution fails closed on any missing/ambiguous symbol.
"""
from datetime import date, datetime

NSE_CM, NSE_FO = 1, 2


class InstrumentMapError(RuntimeError):
    pass


def _parse_expiry(text):
    try:
        return datetime.strptime(str(text).title(), "%d%b%Y").date()
    except ValueError:
        return None


class AngelInstrumentMap:
    def __init__(self):
        self.by_token = {}   # (exchange_type, token) -> instrument_key
        self.by_key = {}     # instrument_key -> (exchange_type, token)

    def add(self, instrument_key, exchange_type, token):
        pair = (int(exchange_type), str(token))
        if pair in self.by_token and self.by_token[pair] != instrument_key:
            raise InstrumentMapError(f"token {pair} mapped to two instruments")
        if instrument_key in self.by_key and self.by_key[instrument_key] != pair:
            raise InstrumentMapError(f"{instrument_key} mapped to two tokens")
        self.by_token[pair] = instrument_key
        self.by_key[instrument_key] = pair

    def key_for(self, exchange_type, token):
        return self.by_token.get((int(exchange_type), str(token)))

    @classmethod
    def build(cls, scrip_master, rows, today=None):
        """rows: runtime feed instruments (symbol, segment, instrument_type, instrument_key).

        NSE_EQ  -> NSE cash, symbol '<SYM>-EQ' (name == SYM)
        NSE_INDEX -> NSE cash index row (instrumenttype AMXIDX) matched by name
        NSE_FO FUTIDX -> NFO FUTIDX, nearest unexpired expiry for the symbol
        """
        today = today or date.today()
        eq, idx, fut = {}, {}, {}
        for r in scrip_master:
            seg, itype = r.get("exch_seg"), r.get("instrumenttype", "")
            name, sym = str(r.get("name", "")).upper(), str(r.get("symbol", "")).upper()
            if seg == "NSE" and sym.endswith("-EQ"):
                eq.setdefault(sym[:-3], []).append(r)
            elif seg == "NSE" and itype == "AMXIDX":
                idx.setdefault(name, []).append(r)
            elif seg == "NFO" and itype == "FUTIDX":
                exp = _parse_expiry(r.get("expiry"))
                if exp and exp >= today:
                    fut.setdefault(name, []).append((exp, r))
        m, missing = cls(), []
        index_names = {"NIFTY": ("NIFTY", "NIFTY 50"), "BANKNIFTY": ("BANKNIFTY", "NIFTY BANK")}
        for row in rows:
            sym, seg, key = str(row["symbol"]).upper(), row.get("segment"), row["instrument_key"]
            if seg == "NSE_EQ":
                hits = eq.get(sym, [])
                if len(hits) != 1:
                    missing.append(f"{sym}(eq:{len(hits)})"); continue
                m.add(key, NSE_CM, hits[0]["token"])
            elif seg == "NSE_INDEX":
                hits = [h for n in index_names.get(sym, (sym,)) for h in idx.get(n, [])]
                hits = list({h["token"]: h for h in hits}.values())
                if len(hits) != 1:
                    missing.append(f"{sym}(idx:{len(hits)})"); continue
                m.add(key, NSE_CM, hits[0]["token"])
            elif seg == "NSE_FO" and row.get("instrument_type") == "FUTIDX":
                hits = sorted(fut.get(sym, []), key=lambda x: x[0])
                if not hits:
                    missing.append(f"{sym}(fut:0)"); continue
                want = row.get("future_expiry")
                pick = [h for h in hits if want and str(h[0]) == str(want)] or hits[:1]
                m.add(key, NSE_FO, pick[0][1]["token"])
            else:
                missing.append(f"{sym}(unsupported:{seg})")
        if missing:
            raise InstrumentMapError("unresolved Angel instruments: " + ", ".join(missing[:25]))
        return m
