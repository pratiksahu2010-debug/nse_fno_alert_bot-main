import gzip,json,hashlib
from pathlib import Path
from datetime import datetime,timezone
class InstrumentMaster:
    @staticmethod
    def parse(raw):
        if raw[:2]==b'\x1f\x8b': raw=gzip.decompress(raw)
        obj=json.loads(raw.decode('utf-8'))
        return obj if isinstance(obj,list) else obj.get('data',[])
    def build_snapshot(self,raw,output,eligible_symbols):
        eligible={str(x).strip().upper() for x in eligible_symbols if str(x).strip()}
        if not eligible: raise ValueError('A reviewed current NSE F&O eligible-underlying list is required; the BOD master alone is not an eligibility authority')
        rows=self.parse(raw); chosen=[]; matched=set()
        for r in rows:
            segment=str(r.get('segment','')); instrument_type=str(r.get('instrument_type','')).upper()
            key=r.get('instrument_key'); symbol=str(r.get('trading_symbol') or r.get('name') or '').upper()
            if key and symbol and segment=='NSE_EQ' and instrument_type in {'EQ',''} and symbol in eligible:
                chosen.append({'instrument_key':key,'symbol':symbol,'name':r.get('name',symbol),'segment':segment,'instrument_type':instrument_type or 'EQ','lot_size':r.get('lot_size'),'exchange_token':r.get('exchange_token')})
                matched.add(symbol)
            if key and segment=='NSE_INDEX' and symbol in {'NIFTY','NIFTY 50','BANKNIFTY','NIFTY BANK'}:
                label='NIFTY' if symbol in {'NIFTY','NIFTY 50'} else 'BANKNIFTY'
                chosen.append({'instrument_key':key,'symbol':label,'name':r.get('name',label),'segment':segment,'instrument_type':'INDEX','lot_size':None,'exchange_token':r.get('exchange_token')})
        missing=sorted(eligible-matched)
        if missing:
            preview=', '.join(missing[:20]); suffix='...' if len(missing)>20 else ''
            raise ValueError(f'Upstox BOD master did not resolve all reviewed NSE F&O underlyings: {len(missing)} missing [{preview}{suffix}]')
        dedup={}
        for x in chosen:
            k=(x['symbol'],x['segment'])
            if k in dedup and dedup[k]['instrument_key']!=x['instrument_key']:
                raise ValueError(f"Multiple Upstox instrument keys found for {x['symbol']}")
            dedup[k]=x
        chosen=list(dedup.values())
        symbols={x['symbol'] for x in chosen}
        if not {'NIFTY','BANKNIFTY'}.issubset(symbols): raise ValueError('Both NIFTY and BANKNIFTY index records must exist in the downloaded master')
        stock_rows=[x for x in chosen if x['segment']=='NSE_EQ']
        if len(stock_rows)!=len(eligible): raise ValueError(f'Expected exactly {len(eligible)} unique NSE_EQ underlyings, found {len(stock_rows)}')
        keys=[x['instrument_key'] for x in chosen]
        if len(keys)!=len(set(keys)): raise ValueError('Duplicate instrument keys found in Upstox master matches')
        digest=hashlib.sha256(json.dumps(chosen,sort_keys=True).encode()).hexdigest()[:16]
        doc={'version':f'NSE_FNO_218_{digest}','refreshed_at':datetime.now(timezone.utc).isoformat(),'source':'Upstox complete BOD instruments JSON + reviewed NSE F&O eligible list','count':len(chosen),'stock_count':len(stock_rows),'instruments':chosen}
        Path(output).parent.mkdir(parents=True,exist_ok=True); Path(output).write_text(json.dumps(doc,indent=2)); return doc


    def resolve_current_month_index_futures(self, raw, today=None):
        """Resolve current-calendar-month NIFTY and BANKNIFTY FUTIDX instruments."""
        from datetime import date, datetime, timezone
        import re

        today = today or datetime.now(timezone.utc).date()
        rows = self.parse(raw)

        def expiry_date(value):
            if value is None:
                return None
            if isinstance(value, (int, float)) or str(value).strip().isdigit():
                try:
                    number = float(value)
                    # Instrument masters may encode expiry as epoch seconds or
                    # milliseconds. Distinguish by magnitude instead of silently
                    # converting second-based values into dates in January 1970.
                    timestamp = number / 1000.0 if abs(number) >= 100_000_000_000 else number
                    return datetime.fromtimestamp(timestamp, tz=timezone.utc).date()
                except (ValueError, OverflowError, OSError):
                    return None
            text_value = str(value).strip()
            try:
                return date.fromisoformat(text_value[:10])
            except ValueError:
                try:
                    normalized = text_value.replace("Z", "+00:00")
                    return datetime.fromisoformat(normalized).date()
                except ValueError:
                    return None

        def canonical_underlying(value):
            token = re.sub(r"[^A-Z0-9]", "", str(value or "").upper())
            if token in {"NIFTY", "NIFTY50", "NIFTY50INDEX"}:
                return "NIFTY"
            if token in {"BANKNIFTY", "NIFTYBANK"}:
                return "BANKNIFTY"
            return token

        def infer_underlying(row):
            explicit = canonical_underlying(
                row.get("underlying_symbol") or row.get("underlying")
            )
            if explicit in {"NIFTY", "BANKNIFTY"}:
                return explicit
            label = str(row.get("trading_symbol") or row.get("name") or "").upper()
            # Test BANKNIFTY first because it contains the word NIFTY.
            if re.search(r"BANK\s*NIFTY|NIFTY\s*BANK", label):
                return "BANKNIFTY"
            if re.search(r"(?<![A-Z])NIFTY(?:\s*50)?(?![A-Z])", label):
                return "NIFTY"
            return ""

        resolved = {}
        for symbol in ("NIFTY", "BANKNIFTY"):
            candidates = []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                if str(row.get("segment", "")).upper() != "NSE_FO":
                    continue
                # Upstox's official complete BOD JSON uses instrument_type="FUT"
                # for both stock and index futures (not "FUTIDX"). Restrict this
                # resolver to INDEX underlyings so equity futures can never match.
                if str(row.get("instrument_type", "")).upper() != "FUT":
                    continue
                if str(row.get("underlying_type", "")).upper() != "INDEX":
                    continue
                key = row.get("instrument_key")
                if not isinstance(key, str) or not key:
                    continue
                underlying = infer_underlying(row)
                if underlying != symbol:
                    continue
                expiry = expiry_date(row.get("expiry"))
                if expiry is None or expiry < today:
                    continue
                if (expiry.year, expiry.month) != (today.year, today.month):
                    continue
                candidates.append((expiry, key, row))
            if not candidates:
                raise ValueError(
                    f"No current-month NSE_FO index FUT instrument resolved for {symbol}; refusing spot-index fallback"
                )
            expiry, key, row = min(candidates, key=lambda item: (item[0], item[1]))
            resolved[symbol] = {
                "instrument_key": key,
                "symbol": symbol,
                "segment": "NSE_FO",
                "instrument_type": "FUT",
                "expiry": expiry.isoformat(),
                "lot_size": row.get("lot_size"),
                "exchange_token": row.get("exchange_token"),
            }
        return resolved
