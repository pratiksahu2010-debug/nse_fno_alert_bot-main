import asyncio
import json
import struct

from app.market_data.angel.instrument_map import AngelInstrumentMap, InstrumentMapError
from app.market_data.angel.login import totp_now
from app.market_data.angel.packet_parser import PacketError, parse_packet
from app.market_data.angel.subscription_manager import (
    PRIORITY_A, PRIORITY_B, SubscriptionLimitError, SubscriptionManager)
from app.market_data.angel.websocket_manager import AngelWebsocketManager

NOW = 1_800_000_000.0


def pkt(token="2885", exch=1, seq=1, ts_ms=int(NOW * 1000), ltp=123456, vol=1000, mode=2):
    head = struct.pack("<bb25sqqi", mode, exch, token.encode().ljust(25, b"\0"), seq, ts_ms, ltp)
    head += b"\0" * 4
    if mode == 1:
        return head
    return head + struct.pack("<qqqddqqqq", 10, 12300, vol, 1.0, 2.0, 1, 2, 3, 4) + b"\0" * (123 - 123)


def test_totp_rfc6238_vector():
    assert totp_now("GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ", at=59, digits=8) == "94287082"


def test_parse_quote_packet():
    p = parse_packet(pkt())
    assert (p.token, p.exchange_type, p.ltp, p.day_volume, p.last_qty) == ("2885", 1, 1234.56, 1000.0, 10.0)
    assert p.exchange_time.tzinfo is not None


def test_parse_rejects_bad_packets():
    for bad in (b"", b"\x02", pkt()[:60], pkt(exch=99), b"\x09" + pkt()[1:], pkt(token="abc")):
        try:
            parse_packet(bad)
        except PacketError:
            continue
        raise AssertionError("accepted malformed packet")


def test_subscription_diff_limit_and_modes():
    s = SubscriptionManager(max_tokens=3, batch_size=2)
    for t in "123":
        s.add(1, t, PRIORITY_A)
    s.add(1, "9", PRIORITY_B)
    sub, unsub = s.reconcile()
    assert sorted(sub[(1, 2)]) == ["1", "2", "3"] and not unsub and s.rejected == [(1, "9")]
    msgs = s.messages(sub, 1)
    assert [len(m["params"]["tokenList"][0]["tokens"]) for m in msgs] == [2, 1]
    s.mark_sent(sub, unsub)
    assert s.reconcile() == ({}, {})
    s.reset_active()
    assert s.reconcile()[0]  # restored after reconnect
    s.add(1, "4", PRIORITY_A)
    try:
        s.reconcile()
    except SubscriptionLimitError:
        pass
    else:
        raise AssertionError("A-priority overflow must raise")


def test_instrument_map_fail_closed():
    master = [{"token": "2885", "symbol": "RELIANCE-EQ", "name": "RELIANCE", "exch_seg": "NSE", "instrumenttype": ""},
              {"token": "99926000", "symbol": "Nifty 50", "name": "Nifty 50", "exch_seg": "NSE", "instrumenttype": "AMXIDX"},
              {"token": "51714", "symbol": "NIFTY30DEC26FUT", "name": "NIFTY", "exch_seg": "NFO",
               "instrumenttype": "FUTIDX", "expiry": "30DEC2026"}]
    rows = [{"symbol": "RELIANCE", "segment": "NSE_EQ", "instrument_key": "NSE_EQ|X"},
            {"symbol": "NIFTY", "segment": "NSE_INDEX", "instrument_key": "NSE_INDEX|Nifty 50"},
            {"symbol": "NIFTY", "segment": "NSE_FO", "instrument_type": "FUTIDX", "instrument_key": "NSE_FO|F"}]
    from datetime import date
    m = AngelInstrumentMap.build(master, rows, today=date(2026, 12, 11))
    assert m.key_for(1, "2885") == "NSE_EQ|X" and m.key_for(2, "51714") == "NSE_FO|F"
    try:
        AngelInstrumentMap.build(master, rows + [{"symbol": "ZZZ", "segment": "NSE_EQ", "instrument_key": "k"}],
                                 today=date(2026, 12, 11))
    except InstrumentMapError:
        pass
    else:
        raise AssertionError("unresolved symbol must fail")


# ---- websocket manager ------------------------------------------------------
class FakeSession:
    jwt = "j"; feed_token = "f"
    def __init__(self): self.invalidated = 0
    async def ensure(self): return self
    def invalidate(self): self.invalidated += 1
    def ws_headers(self): return {}


class FakeWS:
    def __init__(self, frames, sent):
        self.frames, self.sent, self.closed = list(frames), sent, False
    async def send(self, m): self.sent.append(m)
    async def close(self): self.closed = True
    def __aiter__(self): return self
    async def __anext__(self):
        if not self.frames or self.closed:
            raise StopAsyncIteration
        await asyncio.sleep(0)
        return self.frames.pop(0)


class FakeConn:
    def __init__(self, ws): self.ws = ws
    async def __aenter__(self): return self.ws
    async def __aexit__(self, *a): return False


def make_manager(frames_per_conn, ticks, **kw):
    sent, conns = [], iter(frames_per_conn)
    subs = SubscriptionManager()
    subs.add(1, "2885")
    imap = AngelInstrumentMap(); imap.add("NSE_EQ|X", 1, "2885")
    holder = {}

    def connect(url, headers):
        try:
            frames = next(conns)
        except StopIteration:
            holder["m"].running = False
            frames = []
        return FakeConn(FakeWS(frames, sent))

    async def on_tick(t): ticks.append(t)
    kw.setdefault("ping_interval", 999)
    m = AngelWebsocketManager(FakeSession(), subs, imap, on_tick, connect_fn=connect, clock=lambda: NOW,
                              session_open=lambda: True, **kw)
    holder["m"] = m
    return m, sent


def test_ticks_flow_dedupe_and_order(monkeypatch=None):
    ticks = []
    frames = [pkt(seq=1), pkt(seq=1), pkt(seq=3, ts_ms=int(NOW * 1000) + 1000, ltp=123500),
              pkt(seq=2, ts_ms=int(NOW * 1000) - 500), b"\x01bad", "pong"]
    m, sent = make_manager([frames], ticks)
    asyncio.run(asyncio.wait_for(_run_once(m), 5))
    assert [t.price for t in ticks] == [1234.56, 1235.0]
    assert m.duplicate_ticks == 1 and m.out_of_order_ticks == 1 and m.invalid_packets == 1
    assert m.sequence_gaps == 1 and m.last_pong_at == NOW
    assert json.loads(sent[0])["action"] == 1


async def _run_once(m):
    task = asyncio.create_task(m.run())
    for _ in range(50):
        await asyncio.sleep(0.01)
        if m.connection_attempts >= 1 and m.queue.empty() and not m.connected:
            break
    m.running = False
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


def test_overflow_forces_resync_and_unhealthy():
    ticks = []
    frames = [pkt(seq=i, ts_ms=int(NOW * 1000), ltp=100000 + i) for i in range(1, 6)]
    m, _ = make_manager([frames], ticks, queue_size=1)
    m.connected = m.authenticated = True; m.subscribed_at = NOW
    for f in frames:
        m.handle_frame(f)
    assert m.queue_overflows >= 1 and m.needs_resync and not m.feed_fresh()


def test_reconnect_restores_subscriptions_and_gates_during_repair():
    ticks, order = [], []
    async def repair():
        order.append("repair"); await asyncio.sleep(0.05)
    f1 = [pkt(seq=1)]
    f2 = [pkt(seq=5, ts_ms=int(NOW * 1000), ltp=111111)]
    m, sent = make_manager([f1, f2], ticks, before_connect=repair)
    asyncio.run(asyncio.wait_for(_until_done(m), 5))
    subs = [json.loads(s) for s in sent if s.startswith("{")]
    assert len(subs) == m.connection_attempts >= 2 and all(s["action"] == 1 for s in subs)  # restored every connect
    assert m.reconnect_count >= 1 and order == ["repair"]
    assert m.repair_blocked_ticks == 1 and len(ticks) == 1  # tick during repair never reaches strategies


async def _until_done(m):
    await asyncio.wait_for(m.run(), 4)



def test_angel_status_exposes_live_feed_and_queue_diagnostics():
    ticks = []
    manager, _ = make_manager([[]], ticks)
    status = manager.status()
    assert status["active_provider"] == "angel"
    assert status["live_ticks_received"] == 0
    assert "last_packet_age_sec" in status
    assert "last_valid_packet_age_sec" in status
    assert status["heartbeat_failures"] == 0
    assert "queue_high_water" in status


def test_angel_watchdog_closes_socket_when_subscription_never_receives_packet(monkeypatch):
    from app.market_data.angel.websocket_manager import AngelWebsocketManager

    now = {"value": 100.0}
    ticks = []
    manager, _ = make_manager([[]], ticks, first_packet_timeout=2)
    manager._clock = lambda: now["value"]
    manager._session_open = lambda: True
    manager.subscribed_at = 100.0

    class Socket:
        closed = False
        async def close(self):
            self.closed = True

    socket = Socket()

    async def advance(_seconds):
        now["value"] += 1.0

    monkeypatch.setattr("app.market_data.angel.websocket_manager.asyncio.sleep", advance)
    asyncio.run(manager._watchdog(socket))
    assert socket.closed is True


def test_watchdog_closes_when_only_invalid_binary_frames_arrive(monkeypatch):
    now = {"value": 100.0}
    ticks = []
    manager, _ = make_manager([[]], ticks, first_packet_timeout=10)
    manager._clock = lambda: now["value"]
    manager._session_open = lambda: True
    manager.subscribed_at = 100.0
    manager.handle_frame(b"\x01bad")  # raw binary frame arrived, but is malformed

    class Socket:
        closed = False
        async def close(self):
            self.closed = True

    socket = Socket()
    async def advance(_seconds):
        now["value"] += 1.0
    monkeypatch.setattr("app.market_data.angel.websocket_manager.asyncio.sleep", advance)
    asyncio.run(manager._watchdog(socket))
    assert socket.closed is True


def test_heartbeat_closes_socket_when_smartapi_pong_is_missing():
    ticks = []
    manager, _ = make_manager([[]], ticks, ping_interval=0.01, pong_timeout=0.01)

    class Socket:
        closed = False
        sent = []
        async def send(self, message):
            self.sent.append(message)
        async def close(self):
            self.closed = True

    socket = Socket()
    asyncio.run(manager._heartbeat(socket))
    assert socket.sent == ["ping"]
    assert socket.closed is True
    assert manager.heartbeat_failures == 1


def test_heartbeat_accepts_smartapi_text_pong():
    ticks = []
    manager, _ = make_manager([[]], ticks, ping_interval=0.001, pong_timeout=0.1)

    class Socket:
        closed = False
        sent = []
        async def send(self, message):
            self.sent.append(message)
            manager.handle_frame("pong")
        async def close(self):
            self.closed = True

    socket = Socket()
    async def once():
        task = asyncio.create_task(manager._heartbeat(socket))
        await asyncio.sleep(0.01)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    asyncio.run(once())
    assert socket.sent
    assert manager.last_pong_at == NOW
    assert manager.heartbeat_failures == 0
