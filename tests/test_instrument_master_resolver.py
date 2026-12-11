import json
from datetime import date, datetime, timezone

from app.market_data.instrument_master import InstrumentMaster


def test_resolves_index_futures_from_contract_labels_and_epoch_seconds():
    expiry = datetime(2026, 12, 29, tzinfo=timezone.utc)
    rows = [
        {
            "instrument_key": "NSE_FO|NIFTY_FUT",
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "underlying_type": "INDEX",
            "trading_symbol": "NIFTY 29 DEC 26 FUT",
            "expiry": int(expiry.timestamp()),
        },
        {
            "instrument_key": "NSE_FO|BANKNIFTY_FUT",
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "underlying_type": "INDEX",
            "trading_symbol": "BANKNIFTY 29 DEC 26 FUT",
            "expiry": int(expiry.timestamp() * 1000),
        },
    ]

    resolved = InstrumentMaster().resolve_current_month_index_futures(
        json.dumps(rows).encode("utf-8"),
        today=date(2026, 12, 10),
    )

    assert resolved["NIFTY"]["instrument_key"] == "NSE_FO|NIFTY_FUT"
    assert resolved["BANKNIFTY"]["instrument_key"] == "NSE_FO|BANKNIFTY_FUT"
    assert resolved["NIFTY"]["expiry"] == "2026-12-29"
    assert resolved["BANKNIFTY"]["expiry"] == "2026-12-29"


def test_normalizes_explicit_nifty_50_underlying_alias():
    expiry = datetime(2026, 12, 29, tzinfo=timezone.utc)
    rows = [
        {
            "instrument_key": "NSE_FO|NIFTY_FUT",
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "underlying_type": "INDEX",
            "underlying_symbol": "NIFTY 50",
            "expiry": expiry.isoformat(),
        },
        {
            "instrument_key": "NSE_FO|BANKNIFTY_FUT",
            "segment": "NSE_FO",
            "instrument_type": "FUT",
            "underlying_type": "INDEX",
            "underlying_symbol": "NIFTY BANK",
            "expiry": expiry.isoformat(),
        },
    ]

    resolved = InstrumentMaster().resolve_current_month_index_futures(
        json.dumps(rows).encode("utf-8"),
        today=date(2026, 12, 10),
    )

    assert set(resolved) == {"NIFTY", "BANKNIFTY"}
