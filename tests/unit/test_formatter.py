from datetime import datetime,timezone
from app.signals.models import Signal
from app.alerts.formatter import format_signal
def test_put_uses_red_marker():
 s=Signal.create("ABC","ORB_GAP","PUT","ORB",datetime.now(timezone.utc),100)
 txt=format_signal(s,{"entry":100,"sl":105,"tp1":95,"tp2":90,"rr":2})
 assert "🔴" in txt and "Put" in txt and "no order" in txt


def test_call_uses_call_label_and_underlying_levels():
 s=Signal.create("ABC","MOMENTUM_EXPLOSION","CALL","BREAKOUT",datetime.now(timezone.utc),100)
 txt=format_signal(s,{"entry":100,"sl":95,"tp1":105,"tp2":110,"rr":2})
 assert "Call" in txt
 assert "Underlying levels (not option premium)" in txt


def test_option_quote_is_separate_from_underlying_risk_levels():
 s=Signal.create("ABC","BIG_MOMENTUM","CALL","BULLISH",datetime.now(timezone.utc),100)
 txt=format_signal(s,{"entry":100,"sl":95,"tp1":105,"tp2":110,"rr":2},{
  "status":"AVAILABLE","option_type":"CE","strike":100,"expiry":"2026-12-03",
  "ltp":5.0,"bid":4.9,"ask":5.1,"spread_pct":4.0,"volume":1000,"open_interest":5000,
 })
 assert "Option context (quote only)" in txt
 assert "LTP ₹5.00" in txt
 assert "Underlying levels (not option premium)" in txt
