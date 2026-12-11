import json
import pytest
from app.market_data.instrument_master import InstrumentMaster

def test_snapshot_filters_only_reviewed_eligible_equities(tmp_path):
    rows=[
      {'segment':'NSE_EQ','instrument_type':'EQ','instrument_key':'NSE_EQ|AAA','trading_symbol':'AAA','name':'AAA LTD','lot_size':1},
      {'segment':'NSE_EQ','instrument_type':'EQ','instrument_key':'NSE_EQ|BBB','trading_symbol':'BBB','name':'BBB LTD','lot_size':1},
      {'segment':'NSE_INDEX','instrument_type':'INDEX','instrument_key':'NSE_INDEX|Nifty 50','trading_symbol':'Nifty 50','name':'Nifty 50'},
      {'segment':'NSE_INDEX','instrument_type':'INDEX','instrument_key':'NSE_INDEX|Nifty Bank','trading_symbol':'Nifty Bank','name':'Nifty Bank'},
    ]
    out=tmp_path/'universe.json'
    doc=InstrumentMaster().build_snapshot(json.dumps(rows).encode(),out,['AAA'])
    assert doc['count']==3 and {x['symbol'] for x in doc['instruments']}=={'AAA','NIFTY','BANKNIFTY'}
def test_snapshot_requires_reviewed_fo_list(tmp_path):
    with pytest.raises(ValueError): InstrumentMaster().build_snapshot(b'[]',tmp_path/'x.json',[])


def test_resolves_current_month_nifty_and_banknifty_futures():
    from datetime import date
    rows = [
        {"segment":"NSE_FO","instrument_type":"FUT","instrument_key":"NSE_FO|NIFTY_OLD",
         "underlying_symbol":"NIFTY","underlying_type":"INDEX","expiry":"2026-11-24"},
        {"segment":"NSE_FO","instrument_type":"FUT","instrument_key":"NSE_FO|NIFTY_DEC",
         "underlying_symbol":"NIFTY","underlying_type":"INDEX","expiry":"2026-12-29","lot_size":65},
        {"segment":"NSE_FO","instrument_type":"FUT","instrument_key":"NSE_FO|BANK_DEC",
         "underlying_symbol":"BANKNIFTY","underlying_type":"INDEX","expiry":"2026-12-29","lot_size":30},
        {"segment":"NSE_FO","instrument_type":"FUT","instrument_key":"NSE_FO|NIFTY_JAN",
         "underlying_symbol":"NIFTY","underlying_type":"INDEX","expiry":"2027-01-26"},
    ]
    resolved = InstrumentMaster().resolve_current_month_index_futures(
        json.dumps(rows).encode(), today=date(2026,12,10)
    )
    assert resolved["NIFTY"]["instrument_key"] == "NSE_FO|NIFTY_DEC"
    assert resolved["BANKNIFTY"]["instrument_key"] == "NSE_FO|BANK_DEC"
    assert resolved["NIFTY"]["expiry"] == "2026-12-29"


def test_current_month_future_resolution_fails_closed_without_either_index():
    from datetime import date
    rows = [
        {"segment":"NSE_FO","instrument_type":"FUT","instrument_key":"NSE_FO|NIFTY",
         "underlying_symbol":"NIFTY","underlying_type":"INDEX","expiry":"2026-12-29"}
    ]
    with pytest.raises(ValueError, match="BANKNIFTY"):
        InstrumentMaster().resolve_current_month_index_futures(
            json.dumps(rows).encode(), today=date(2026,12,10)
        )
