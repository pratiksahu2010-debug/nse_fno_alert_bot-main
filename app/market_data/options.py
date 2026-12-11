"""Strict Upstox option-chain selection for signal context (never order execution)."""
from math import isfinite


def resolve_nearest_option(
    chain_payload,
    direction,
    spot_price,
    expiry,
    max_spread_pct=2.0,
    min_volume=1000,
    min_open_interest=5000,
):
    """Prefer the nearest one-step ITM contract, then ATM; never select OTM.

    The one-step ITM quote is preferred only when it passes every liquidity and
    spread check. If it does not, a liquid ATM quote is the sole fallback.
    """
    if direction not in {"CALL", "PUT"}:
        return {"status": "UNAVAILABLE", "reason": "invalid_direction"}
    try:
        spot = float(spot_price)
        spread_limit = float(max_spread_pct)
        volume_floor = float(min_volume)
        oi_floor = float(min_open_interest)
    except (TypeError, ValueError, OverflowError):
        return {"status": "UNAVAILABLE", "reason": "invalid_option_selection_parameters"}
    if not isfinite(spot) or spot <= 0:
        return {"status": "UNAVAILABLE", "reason": "invalid_underlying_price"}
    if (
        not isfinite(spread_limit) or spread_limit <= 0
        or not isfinite(volume_floor) or volume_floor < 0
        or not isfinite(oi_floor) or oi_floor < 0
    ):
        return {"status": "UNAVAILABLE", "reason": "invalid_option_selection_parameters"}

    data = chain_payload.get("data") if isinstance(chain_payload, dict) else None
    if not isinstance(data, list) or not data:
        return {"status": "UNAVAILABLE", "reason": "empty_option_chain"}

    strikes = set()
    rows_by_strike = {}
    for row in data:
        if not isinstance(row, dict):
            continue
        try:
            strike = float(row.get("strike_price"))
        except (TypeError, ValueError, OverflowError):
            continue
        if not isfinite(strike) or strike <= 0:
            continue
        strikes.add(strike)
        rows_by_strike.setdefault(strike, []).append(row)
    ordered_strikes = sorted(strikes)
    if not ordered_strikes:
        return {"status": "UNAVAILABLE", "reason": "no_valid_strikes"}

    # Resolve ATM deterministically. On an exact tie, choose the ITM-side strike.
    if direction == "CALL":
        atm_index = min(
            range(len(ordered_strikes)),
            key=lambda index: (abs(ordered_strikes[index] - spot),
                               0 if ordered_strikes[index] <= spot else 1),
        )
        itm_index = atm_index - 1
    else:
        atm_index = min(
            range(len(ordered_strikes)),
            key=lambda index: (abs(ordered_strikes[index] - spot),
                               0 if ordered_strikes[index] >= spot else 1),
        )
        itm_index = atm_index + 1

    preferred = []
    if 0 <= itm_index < len(ordered_strikes):
        preferred.append((ordered_strikes[itm_index], "ONE_STEP_ITM"))
    preferred.append((ordered_strikes[atm_index], "ATM"))

    side_key = "call_options" if direction == "CALL" else "put_options"
    for strike, selection in preferred:
        candidates = []
        for row in rows_by_strike.get(strike, []):
            option = row.get(side_key)
            if not isinstance(option, dict):
                continue
            market = option.get("market_data") or {}
            if not isinstance(market, dict):
                continue
            try:
                ltp = float(market.get("ltp"))
                bid = float(market.get("bid_price"))
                ask = float(market.get("ask_price"))
                volume = float(market.get("volume") or 0)
                oi = float(market.get("oi") or 0)
            except (TypeError, ValueError, OverflowError):
                continue
            if not all(isfinite(value) for value in (ltp, bid, ask, volume, oi)):
                continue
            if (
                ltp <= 0 or bid <= 0 or ask <= 0 or ask < bid
                or volume < volume_floor or oi < oi_floor
            ):
                continue
            midpoint = (ask + bid) / 2
            if midpoint <= 0:
                continue
            spread_pct = ((ask - bid) / midpoint) * 100
            if spread_pct > spread_limit:
                continue
            instrument_key = option.get("instrument_key")
            if not isinstance(instrument_key, str) or not instrument_key.strip():
                continue
            greeks = option.get("option_greeks")
            if not isinstance(greeks, dict):
                greeks = {}
            candidates.append((
                spread_pct,
                -volume,
                {
                    "status": "AVAILABLE",
                    "instrument_key": instrument_key,
                    "trading_symbol": option.get("trading_symbol"),
                    "option_type": "CE" if direction == "CALL" else "PE",
                    "strike": strike,
                    "selection": selection,
                    "expiry": expiry,
                    "ltp": ltp,
                    "bid": bid,
                    "ask": ask,
                    "spread_pct": round(spread_pct, 3),
                    "volume": int(volume),
                    "open_interest": int(oi),
                    "delta": greeks.get("delta"),
                    "iv": greeks.get("iv"),
                    "underlying_spot": spot,
                    "note": "Option quote context only; underlying risk levels are not option-premium targets.",
                },
            ))
        if candidates:
            candidates.sort(key=lambda item: item[:2])
            return candidates[0][2]

    return {
        "status": "UNAVAILABLE",
        "reason": "no_atm_or_one_step_itm_contract_passed_liquidity_and_spread_checks",
    }

def resolve_hybrid_option_suggestions(
    chain_payload, direction, spot_price, expiry, contracts=None,
    max_spread_pct=2.0, min_volume=1000, min_open_interest=5000,
):
    """Return only liquid, tight-spread ATM and one-step OTM quote suggestions."""
    if direction not in {"CALL", "PUT"}:
        return {"status": "UNAVAILABLE", "reason": "invalid_direction", "suggestions": []}
    try:
        spot = float(spot_price)
        spread_limit = float(max_spread_pct)
        volume_floor = float(min_volume)
        oi_floor = float(min_open_interest)
    except (TypeError, ValueError, OverflowError):
        return {"status": "UNAVAILABLE", "reason": "invalid_option_selection_parameters", "suggestions": []}
    if (not all(isfinite(x) for x in (spot, spread_limit, volume_floor, oi_floor))
            or spot <= 0 or spread_limit <= 0 or volume_floor < 0 or oi_floor < 0):
        return {"status": "UNAVAILABLE", "reason": "invalid_option_selection_parameters", "suggestions": []}

    data = chain_payload.get("data") if isinstance(chain_payload, dict) else None
    if not isinstance(data, list) or not data:
        return {"status": "UNAVAILABLE", "reason": "empty_option_chain", "suggestions": []}
    side_key = "call_options" if direction == "CALL" else "put_options"
    type_label = "CE" if direction == "CALL" else "PE"
    contract_by_key = {
        row.get("instrument_key"): row for row in (contracts or [])
        if isinstance(row, dict) and row.get("instrument_key")
    }
    valid = []
    for row in data:
        if not isinstance(row, dict):
            continue
        try:
            strike = float(row.get("strike_price"))
        except (TypeError, ValueError, OverflowError):
            continue
        if not isfinite(strike) or strike <= 0:
            continue
        option = row.get(side_key)
        if not isinstance(option, dict):
            continue
        key = option.get("instrument_key")
        market = option.get("market_data") or {}
        if not isinstance(key, str) or not key.strip() or not isinstance(market, dict):
            continue
        try:
            ltp = float(market.get("ltp"))
            bid = float(market.get("bid_price"))
            ask = float(market.get("ask_price"))
            volume = float(market.get("volume") or 0)
            oi = float(market.get("oi") or 0)
        except (TypeError, ValueError, OverflowError):
            continue
        if (not all(isfinite(x) for x in (ltp, bid, ask, volume, oi))
                or ltp <= 0 or bid <= 0 or ask < bid
                or volume < volume_floor or oi < oi_floor):
            continue
        midpoint = (bid + ask) / 2
        if midpoint <= 0:
            continue
        spread = ((ask - bid) / midpoint) * 100
        if not isfinite(spread) or spread > spread_limit:
            continue
        contract = contract_by_key.get(key, {})
        valid.append({
            "strike": strike, "option_type": type_label, "expiry": expiry,
            "instrument_key": key,
            "trading_symbol": option.get("trading_symbol") or contract.get("trading_symbol"),
            "ltp": ltp, "bid": bid, "ask": ask, "spread_pct": round(spread, 3),
            "volume": int(volume), "open_interest": int(oi),
            "lot_size": contract.get("lot_size"),
        })
    if not valid:
        return {"status": "UNAVAILABLE", "reason": "no_contract_passed_liquidity_and_spread_checks", "suggestions": []}

    # Select the closest quality-passing strike as ATM; the OTM suggestion
    # must also pass identical quote-quality checks.
    atm = min(valid, key=lambda item: (abs(item["strike"] - spot), item["spread_pct"], -item["volume"]))
    if direction == "CALL":
        otm_rows = [item for item in valid if item["strike"] > atm["strike"]]
        otm = min(otm_rows, key=lambda item: item["strike"]) if otm_rows else None
    else:
        otm_rows = [item for item in valid if item["strike"] < atm["strike"]]
        otm = max(otm_rows, key=lambda item: item["strike"]) if otm_rows else None
    suggestions = [{"label": "ATM / near-ATM", **atm}]
    if otm is not None:
        suggestions.append({"label": "One strike OTM", **otm})
    return {
        "status": "AVAILABLE", "expiry": expiry, "suggestions": suggestions,
        "selection_quality": {
            "max_spread_pct": spread_limit,
            "min_volume": volume_floor,
            "min_open_interest": oi_floor,
        },
        "note": "Only liquidity- and spread-qualified quotes shown; informational only, no orders are placed.",
    }
