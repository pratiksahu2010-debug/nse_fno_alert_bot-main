from datetime import datetime, timezone
from app.risk.trade_manager import TradeState, session_expiry_reason
def test_tp1_then_breakeven_then_trailing_stop():
 s=TradeState(entry=100,stop=95,direction='CALL')
 assert s.on_candle(106,101,105,110)==['TP1_HIT'] and s.stop==100
 assert s.on_candle(104,102,105,110,swing=102)==[] and s.stop==102
 assert s.on_candle(103,101,105,110,swing=101)==['TRAILING_SL_HIT']
def test_same_bar_tp1_tp2_only_books_tp1():
 s=TradeState(entry=100,stop=95,direction='CALL')
 assert s.on_candle(112,99,105,110)==['TP1_HIT']


def test_intraday_signal_expires_at_1530_ist_or_on_a_later_session():
 signal_time = datetime(2026, 12, 7, 4, 0, tzinfo=timezone.utc)
 assert session_expiry_reason(
  signal_time, datetime(2026, 12, 7, 9, 59, tzinfo=timezone.utc)
 ) is None
 assert session_expiry_reason(
  signal_time, datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
 ) == "SESSION_CLOSE"
 assert session_expiry_reason(
  signal_time, datetime(2026, 12, 8, 3, 45, tzinfo=timezone.utc)
 ) == "PREVIOUS_SESSION"


def _candle(end, high, low, close):
 from types import SimpleNamespace
 return SimpleNamespace(end=end,high=high,low=low,close=close)


def test_momentum_call_t1_is_fifty_percent_and_moves_stop_to_entry():
 from datetime import timedelta
 from app.risk.trade_manager import advance_momentum_explosion_trade
 start=datetime(2026,12,10,4,30,tzinfo=timezone.utc)
 state={"state":"ENTRY_ACTIVE","entry":100.0,"atr":2.0,"box_high":100.0,
        "box_low":96.0,"original_sl":98.0,"trail_sl":98.0,"tp1_hit":False}
 events=advance_momentum_explosion_trade(
  state,"CALL",_candle(start+timedelta(minutes=5),104,100.5,103.5),
  [_candle(start+timedelta(minutes=5),104,100.5,103.5)]
 )
 assert events==["T1_PARTIAL"]
 assert state["tp1_hit"] is True
 assert state["partial_exit_pct"]==50
 assert state["trail_sl"]==100.0
 assert state["state"]=="BREAKEVEN_ACTIVE"


def test_momentum_put_uses_08_atr_trail_and_box_reentry_exit():
 from datetime import timedelta
 from app.risk.trade_manager import advance_momentum_explosion_trade
 start=datetime(2026,12,10,4,30,tzinfo=timezone.utc)
 state={"state":"BREAKEVEN_ACTIVE","entry":100.0,"atr":2.0,"box_high":104.0,
        "box_low":99.0,"original_sl":102.0,"trail_sl":100.0,"tp1_hit":True}
 bars=[_candle(start+timedelta(minutes=5),99.0,96.0,99.5)]
 events=advance_momentum_explosion_trade(
  state,"PUT",bars[-1],bars
 )
 # Put T1 is 97.4; the post-T1 trail is lowest low + 0.8 ATR = 97.6.
 assert events==["BOX_REENTRY_EXIT"]
 assert state["trail_sl"]==97.6
 assert state["state"]=="CLOSED"


def test_momentum_call_time_stop_after_three_bars_without_half_atr_progress():
 from datetime import timedelta
 from app.risk.trade_manager import advance_momentum_explosion_trade
 start=datetime(2026,12,10,4,30,tzinfo=timezone.utc)
 bars=[_candle(start+timedelta(minutes=5*i),100.4,99.5,100.1) for i in (1,2,3)]
 state={"state":"ENTRY_ACTIVE","entry":100.0,"atr":2.0,"box_high":99.0,
        "box_low":95.0,"original_sl":98.0,"trail_sl":98.0,"tp1_hit":False}
 events=advance_momentum_explosion_trade(state,"CALL",bars[-1],bars)
 assert events==["TIME_STOP"]
 assert state["state"]=="CLOSED"


def test_momentum_force_exit_at_1515_ist():
 from datetime import timedelta
 from app.risk.trade_manager import advance_momentum_explosion_trade
 # 09:15 IST = 03:45 UTC; 15:15 IST = 09:45 UTC.
 end=datetime(2026,12,10,9,45,tzinfo=timezone.utc)
 bar=_candle(end,101.0,99.5,100.5)
 state={"state":"ENTRY_ACTIVE","entry":100.0,"atr":2.0,"box_high":98.0,
        "box_low":94.0,"original_sl":98.0,"trail_sl":98.0,"tp1_hit":False}
 assert advance_momentum_explosion_trade(state,"CALL",bar,[bar])==["SESSION_FORCE_EXIT"]


def test_momentum_exit_bars_exclude_the_partial_bar_that_contains_entry():
    from datetime import timedelta
    from types import SimpleNamespace
    from app.risk.trade_manager import completed_candles_after_entry
    start = datetime(2026, 12, 10, 4, 15, tzinfo=timezone.utc)
    bars = [
        SimpleNamespace(start=start, end=start + timedelta(minutes=5)),
        SimpleNamespace(start=start + timedelta(minutes=5), end=start + timedelta(minutes=10)),
        SimpleNamespace(start=start + timedelta(minutes=10), end=start + timedelta(minutes=15)),
    ]
    selected = completed_candles_after_entry(
        bars, start + timedelta(minutes=2)
    )
    assert selected == bars[1:]
