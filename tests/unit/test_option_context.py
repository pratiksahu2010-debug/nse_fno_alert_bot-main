from app.market_data.options import resolve_nearest_option, resolve_hybrid_option_suggestions


def _option(key, symbol, ltp=5.0, bid=4.98, ask=5.02, volume=2000, oi=8000, delta=0.5):
    return {
        "instrument_key": key,
        "trading_symbol": symbol,
        "market_data": {
            "ltp": ltp, "bid_price": bid, "ask_price": ask,
            "volume": volume, "oi": oi,
        },
        "option_greeks": {"delta": delta, "iv": 20},
    }


def chain():
    return {
        "data": [
            {
                "strike_price": 95,
                "call_options": _option("NSE_FO|CALL95", "ABC95CE", delta=0.7),
                "put_options": _option("NSE_FO|PUT95", "ABC95PE", delta=-0.3),
            },
            {
                "strike_price": 100,
                "call_options": _option("NSE_FO|CALL100", "ABC100CE", delta=0.5),
                "put_options": _option("NSE_FO|PUT100", "ABC100PE", delta=-0.5),
            },
            {
                "strike_price": 105,
                "call_options": _option("NSE_FO|CALL105", "ABC105CE", delta=0.3),
                "put_options": _option("NSE_FO|PUT105", "ABC105PE", delta=-0.7),
            },
            {
                "strike_price": 110,
                "call_options": _option(
                    "NSE_FO|ILLIQUID", "ABC110CE",
                    bid=0.5, ask=1.5, volume=0, oi=0,
                ),
            },
        ]
    }


def test_resolver_prefers_one_step_itm_for_call_and_put():
    call = resolve_nearest_option(chain(), "CALL", 101, "2026-12-03")
    put = resolve_nearest_option(chain(), "PUT", 99, "2026-12-03")
    assert call["status"] == "AVAILABLE"
    assert call["option_type"] == "CE"
    assert call["instrument_key"] == "NSE_FO|CALL95"
    assert call["selection"] == "ONE_STEP_ITM"
    assert put["status"] == "AVAILABLE"
    assert put["option_type"] == "PE"
    assert put["instrument_key"] == "NSE_FO|PUT105"
    assert put["selection"] == "ONE_STEP_ITM"


def test_resolver_falls_back_to_atm_when_one_step_itm_is_illiquid():
    payload = chain()
    payload["data"][0]["call_options"]["market_data"]["oi"] = 0
    payload["data"][0]["call_options"]["market_data"]["volume"] = 0
    result = resolve_nearest_option(payload, "CALL", 101, "2026-12-03")
    assert result["status"] == "AVAILABLE"
    assert result["instrument_key"] == "NSE_FO|CALL100"
    assert result["selection"] == "ATM"


def test_resolver_rejects_wide_spread_or_missing_liquidity():
    invalid = chain()
    invalid["data"][0]["call_options"]["market_data"]["bid_price"] = 0.5
    invalid["data"][0]["call_options"]["market_data"]["ask_price"] = 1.5
    # The resolver is allowed to fall back to ATM, so make that candidate
    # fail liquidity too before asserting that no contract is available.
    invalid["data"][1]["call_options"]["market_data"]["volume"] = 0
    invalid["data"][1]["call_options"]["market_data"]["oi"] = 0
    result = resolve_nearest_option(
        invalid, "CALL", 100, "2026-12-03",
        max_spread_pct=2.0, min_volume=1000, min_open_interest=5000,
    )
    assert result["status"] == "UNAVAILABLE"
    assert result["reason"] == "no_atm_or_one_step_itm_contract_passed_liquidity_and_spread_checks"


def test_resolver_never_reaches_for_farther_strikes_or_otm_contracts():
    payload = chain()
    payload["data"][0]["call_options"]["market_data"]["oi"] = 0
    payload["data"][1]["call_options"]["market_data"]["oi"] = 0
    result = resolve_nearest_option(payload, "CALL", 101, "2026-12-03")
    assert result["status"] == "UNAVAILABLE"


def test_resolver_fails_closed_for_invalid_side_or_empty_chain():
    assert resolve_nearest_option({}, "LONG", 100, "2026-12-03")["status"] == "UNAVAILABLE"
    assert resolve_nearest_option({"data": []}, "CALL", 100, "2026-12-03")["status"] == "UNAVAILABLE"


def test_resolver_fails_closed_for_non_finite_quote_values():
    payload = chain()
    payload["data"][0]["call_options"]["market_data"]["ask_price"] = float("nan")
    result = resolve_nearest_option(payload, "CALL", 101, "2026-12-03")
    assert result["instrument_key"] == "NSE_FO|CALL100"


def test_hybrid_suggestions_require_liquid_tight_spread_quotes_for_both_strikes():
    result = resolve_hybrid_option_suggestions(
        chain(), "CALL", 100, "2026-12-03",
        max_spread_pct=2.0, min_volume=1000, min_open_interest=5000,
    )
    assert result["status"] == "AVAILABLE"
    assert [item["strike"] for item in result["suggestions"]] == [100.0, 105.0]
    assert all(item["spread_pct"] <= 2.0 for item in result["suggestions"])
    assert all(item["volume"] >= 1000 and item["open_interest"] >= 5000
               for item in result["suggestions"])


def test_hybrid_suggestions_drop_wide_spread_otm_but_keep_valid_atm():
    payload = chain()
    payload["data"][2]["call_options"]["market_data"]["ask_price"] = 7.0
    result = resolve_hybrid_option_suggestions(
        payload, "CALL", 100, "2026-12-03",
        max_spread_pct=2.0, min_volume=1000, min_open_interest=5000,
    )
    assert result["status"] == "AVAILABLE"
    assert len(result["suggestions"]) == 1
    assert result["suggestions"][0]["strike"] == 100.0


def test_hybrid_suggestions_fail_closed_when_no_contract_passes_quality():
    payload = chain()
    for row in payload["data"]:
        option = row.get("call_options")
        if option:
            option["market_data"]["volume"] = 0
    result = resolve_hybrid_option_suggestions(
        payload, "CALL", 100, "2026-12-03",
        max_spread_pct=2.0, min_volume=1000, min_open_interest=5000,
    )
    assert result["status"] == "UNAVAILABLE"
    assert result["suggestions"] == []
