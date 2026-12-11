from zoneinfo import ZoneInfo
from math import isfinite
IST=ZoneInfo("Asia/Kolkata")


def _quote_number(value, places=2):
    """Format optional quote fields without failing an otherwise valid alert."""
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return "n/a"
    return f"{number:.{places}f}" if isfinite(number) else "n/a"
def format_signal(signal,levels,options=None):
    d=signal.direction
    if d not in {"CALL","PUT"}: raise ValueError("Signal direction must be CALL or PUT")
    direction_label="Call" if d=="CALL" else "Put"
    if d=="CALL" and not (levels["sl"]<levels["entry"]<levels["tp1"]<=levels["tp2"]):raise ValueError("Invalid CALL price ordering")
    if d=="PUT" and not (levels["sl"]>levels["entry"]>levels["tp1"]>=levels["tp2"]):raise ValueError("Invalid PUT price ordering")
    stamp=signal.timestamp.astimezone(IST).strftime("%d-%b-%Y %H:%M IST")
    marker="🟢" if d=="CALL" else "🔴"
    opt=options or {"status":"UNAVAILABLE"}
    if opt.get("status") == "AVAILABLE":
        option_line = (
            f"Option context (quote only): {opt.get('option_type')} {opt.get('strike')} "
            f"{opt.get('expiry')} | LTP ₹{_quote_number(opt.get('ltp'))} | "
            f"Bid/Ask ₹{_quote_number(opt.get('bid'))}/{_quote_number(opt.get('ask'))} | "
            f"Spread {_quote_number(opt.get('spread_pct'))}% | Vol {opt.get('volume', 'n/a')} | OI {opt.get('open_interest', 'n/a')}"
        )
    else:
        option_line = f"Options context: UNAVAILABLE ({opt.get('reason', 'not_resolved')})"
    if signal.module == "MOMENTUM_EXPLOSION":
        m = signal.metadata
        validation = m.get("call_validation") if d == "CALL" else m.get("put_validation")
        entry_line = (
            "WAIT FOR PULLBACK — no entry taken; breakout extension exceeded 0.6 ATR"
            if m.get("wait_for_pullback") else
            f"Underlying levels (not option premium):\nEntry: ₹{levels['entry']:.2f} | SL: ₹{levels['sl']:.2f} | T1 (50%): ₹{levels['tp1']:.2f}\nAfter T1: stop moves to entry; remaining 50% uses the ATR trail."
        )
        metrics = (
            f"RVOL: {m.get('rvol', 0):.2f} | ADX: {m.get('adx', 0):.1f} | "
            f"RSI: {m.get('rsi', 0):.1f}"
        )
        validation_line = f"Validation: {validation}" if validation else ""
        return (
            f"{marker} {signal.symbol} — {direction_label} MOMENTUM EXPLOSION\n"
            f"Setup: {signal.setup}\nTime: {stamp}\n{entry_line}\n"
            f"{metrics}\n{validation_line}\n{option_line}\n"
            "PAPER MODE — signal only; no order has been placed."
        )
    return (f"{marker} {signal.symbol} — {signal.module.replace('_',' ')} {direction_label}\nSetup: {signal.setup}\nTime: {stamp}\n\nUnderlying levels (not option premium):\nEntry: ₹{levels['entry']:.2f} | SL: ₹{levels['sl']:.2f} | TP1: ₹{levels['tp1']:.2f} | TP2: ₹{levels['tp2']:.2f}\nRisk/Reward: 1:{levels['rr']:.2f}\n{option_line}\nModule: {signal.module} | Relation: {signal.relation}\nAlert only — no order has been placed.")

def format_hybrid_signal(signal, levels, options=None):
    """Readable PAPER signal with underlying risk and clearly non-executable option context."""
    meta = signal.metadata
    side = signal.direction
    tier = meta.get("tier", "A")
    stamp = signal.timestamp.astimezone(IST).strftime("%d-%b-%Y %H:%M IST")
    label = "BUY CALL" if side == "CALL" else "BUY PUT"
    size = "Full size (informational)" if tier == "A" else "Half size (informational)"
    rows = (options or {}).get("suggestions") or []
    if rows:
        option_lines = [
            f"{item.get('label')}: {item.get('option_type')} {item.get('strike')} {item.get('expiry')} "
            f"| LTP ₹{item.get('ltp'):.2f}" if item.get("ltp") is not None
            else f"{item.get('label')}: {item.get('option_type')} {item.get('strike')} {item.get('expiry')}"
            for item in rows
        ]
        lot = next((item.get("lot_size") for item in rows if item.get("lot_size")), None)
        expiry_line = f"Nearest weekly/monthly expiry: {options.get('expiry')}\n" if (options or {}).get("expiry") else ""
        option_text = expiry_line + "\n".join(option_lines) + (f"\nLot size: {lot}" if lot else "\nLot size: unavailable from contract master")
    else:
        option_text = f"Option context unavailable: {(options or {}).get('reason', 'not_resolved')}"
    return (
        f"{'🟢' if side == 'CALL' else '🔴'} {'PAPER' if meta.get('paper_mode', True) else 'SIGNAL'} — {signal.symbol} {label}\n"
        f"Tier {tier} — {size}\nSignal time: {stamp}\n"
        f"Underlying entry: ₹{levels['entry']:.2f}\n"
        f"Underlying SL: ₹{levels['sl']:.2f}\nUnderlying target: ₹{levels['tp1']:.2f}\n"
        f"Risk/reward: 1:{levels['rr']:.2f}\n"
        f"ATR: {meta['atr']:.4f}\n"
        f"EMA9 / EMA21: {meta['ema9']:.4f} / {meta['ema21']:.4f}\n"
        f"VWAP: {meta['vwap']:.4f}\nRSI: {meta['rsi']:.2f}\n"
        f"ADX: {meta['adx']:.2f} (+DI {meta['plus_di']:.2f} / -DI {meta['minus_di']:.2f})\n"
        f"RVOL: {meta['rvol']:.2f}\nEMA gap: {meta['ema_gap_pct']:.4f}%\n"
        f"VWAP distance: {meta['vwap_dist_pct']:.4f}%\n\n"
        f"Option suggestions (quote context only):\n{option_text}\n"
        "Premium is informational only; strategy levels and backtest are on the underlying.\n"
        "Signal-only PAPER alert — no order has been placed."
    )
