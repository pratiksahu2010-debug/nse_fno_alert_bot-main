import asyncio
from types import SimpleNamespace

from app.market_data.websocket_manager import WebsocketManager


async def collect(items):
    items.append("tick")


def manager(status, key="NSE_EQ|TEST"):
    seen = []
    ws = WebsocketManager(
        client=None,
        keys=[key],
        decoder=lambda payload: payload,
        on_tick=lambda tick: collect(seen),
    )
    ws.connected = True
    ws.subscribed_at = 1.0
    ws.market_status = {"NSE_EQ": status}
    return ws, seen


def test_only_normal_open_is_market_active():
    for status in ("PRE_OPEN_START", "PRE_OPEN_END", "CLOSING_START", "CLOSING_END", "NORMAL_CLOSE", "UNKNOWN_99"):
        ws, _ = manager(status)
        assert ws.market_active is False
        assert ws.instrument_market_open("NSE_EQ|TEST") is False


def test_normal_open_segment_is_eligible():
    ws, _ = manager("NORMAL_OPEN")
    assert ws.market_active is True
    assert ws.instrument_market_open("NSE_EQ|TEST") is True


def test_mixed_segment_status_blocks_only_non_open_segment():
    ws, _ = manager("NORMAL_OPEN")
    ws.market_status["NSE_FO"] = "NORMAL_CLOSE"
    assert ws.instrument_market_open("NSE_EQ|TEST") is True
    assert ws.instrument_market_open("NSE_FO|TEST") is False


def test_preopen_live_ticks_are_diagnostic_only_and_never_reach_strategy():
    ws, seen = manager("PRE_OPEN_START")
    tick = SimpleNamespace(instrument_key="NSE_EQ|TEST")
    asyncio.run(ws._handle_payload({
        "packet_type": "live_feed", "ticks": [tick], "market_status": {},
    }))
    assert ws.received_live_ticks == 1
    assert ws.blocked_market_ticks == 1
    assert seen == []


def test_normal_open_live_tick_reaches_strategy_callback():
    ws, seen = manager("NORMAL_OPEN")
    tick = SimpleNamespace(instrument_key="NSE_EQ|TEST")
    asyncio.run(ws._handle_payload({
        "packet_type": "live_feed", "ticks": [tick], "market_status": {},
    }))
    assert ws.received_live_ticks == 1
    assert ws.blocked_market_ticks == 0
    assert seen == ["tick"]


def test_stale_keys_only_include_normal_open_instruments():
    ws, _ = manager("NORMAL_OPEN")
    ws.keys = ["NSE_EQ|ACTIVE", "NSE_FO|CLOSED"]
    ws.market_status["NSE_FO"] = "NORMAL_CLOSE"
    assert ws.eligible_keys() == ["NSE_EQ|ACTIVE"]
    assert ws.stale_keys() == ["NSE_EQ|ACTIVE"]


def test_cas_status_blocks_segment_even_when_segment_status_is_normal_open():
    ws, seen = manager("NORMAL_OPEN")
    ws.cas_market_status = {"NSE_EQ": {"status": "CAS_M_STOP", "updated_time": 123}}
    tick = SimpleNamespace(instrument_key="NSE_EQ|TEST")
    asyncio.run(ws._handle_payload({
        "packet_type": "live_feed", "ticks": [tick], "market_status": {},
    }))
    assert ws.instrument_market_open("NSE_EQ|TEST") is False
    assert ws.blocked_market_ticks == 1
    assert seen == []



def test_unclassified_instrument_segment_is_reported_and_not_eligible():
    ws, _ = manager("NORMAL_OPEN")
    ws.keys = ["NSE_EQ|KNOWN", "NSE_INDEX|MISSING"]
    assert ws.eligible_keys() == ["NSE_EQ|KNOWN", "NSE_INDEX|MISSING"]
    assert ws.unclassified_keys() == []


def test_index_is_eligible_when_nse_equity_segment_is_explicitly_open():
    ws, seen = manager("NORMAL_OPEN", key="NSE_INDEX|Nifty 50")
    tick = SimpleNamespace(instrument_key="NSE_INDEX|Nifty 50")

    asyncio.run(ws._handle_payload({
        "packet_type": "live_feed", "ticks": [tick], "market_status": {},
    }))

    assert ws.market_active is True
    assert ws.instrument_market_open("NSE_INDEX|Nifty 50") is True
    assert ws.eligible_keys() == ["NSE_INDEX|Nifty 50"]
    assert ws.unclassified_keys() == []
    assert ws.blocked_market_ticks == 0
    assert seen == ["tick"]


def test_index_inherits_nse_equity_cas_and_preopen_blocks():
    ws, _ = manager("NORMAL_OPEN", key="NSE_INDEX|Nifty 50")
    ws.cas_market_status = {"NSE_EQ": {"status": "CAS_M_STOP"}}
    assert ws.instrument_market_open("NSE_INDEX|Nifty 50") is False

    ws.cas_market_status = {}
    ws.pre_open_session_status = {"NSE_EQ": {"status": "PRE_OPEN_END"}}
    assert ws.instrument_market_open("NSE_INDEX|Nifty 50") is False


def test_index_remains_unclassified_if_neither_index_nor_equity_status_exists():
    ws, _ = manager("NORMAL_OPEN")
    ws.keys = ["NSE_INDEX|Nifty 50"]
    ws.market_status = {}
    assert ws.instrument_market_open("NSE_INDEX|Nifty 50") is False
    assert ws.unclassified_keys() == ["NSE_INDEX|Nifty 50"]


def test_explicit_index_market_status_takes_precedence_over_equity_fallback():
    ws, _ = manager("NORMAL_OPEN", key="NSE_INDEX|Nifty 50")
    ws.market_status["NSE_INDEX"] = "NORMAL_CLOSE"
    assert ws.instrument_market_open("NSE_INDEX|Nifty 50") is False
    assert ws.market_closed is True

    ws.market_status["NSE_INDEX"] = "NORMAL_OPEN"
    ws.cas_market_status = {"NSE_INDEX": {"status": "CAS_M_STOP"}}
    assert ws.instrument_market_open("NSE_INDEX|Nifty 50") is False
