"""Angel One SmartWebSocketV2 manager (single connection, bounded queue).

Exposes the same health surface the runtime/readiness code already reads from
the Upstox WebsocketManager (connected, feed_fresh, tick_age_seconds, stale_keys,
eligible_keys, unclassified_keys, repairing, reconnect_count, ...), so it can be
swapped in later without touching strategies.

The receive loop only parses and enqueues; a separate consumer awaits on_tick.
Queue overflow is counted and forces a resync (reconnect + before_connect repair);
the feed is reported unhealthy until that completes.
"""
import asyncio
import json
import logging
import random
import time
from datetime import datetime

from ..models import Tick
from .packet_parser import IST, PacketError, parse_packet

log = logging.getLogger(__name__)
WS_URL = "wss://smartapisocket.angelone.in/smart-stream"
AUTH_HINTS = ("token", "unauthor", "invalid", "expired", "session", "403", "401")


def _default_connect(url, headers):
    import websockets
    return websockets.connect(url, additional_headers=headers, ping_interval=None,
                              close_timeout=10, max_size=2_000_000, compression=None,
                              open_timeout=20, proxy=None)


def _session_open(now=None):
    n = now or datetime.now(IST)
    return n.weekday() < 5 and (9, 15) <= (n.hour, n.minute) < (15, 30)


class AngelWebsocketManager:
    def __init__(self, session, subscriptions, instrument_map, on_tick, *, before_connect=None,
                 stale_seconds=30, signal_stale_seconds=5, ping_interval=30, pong_timeout=10, queue_size=5000,
                 first_packet_timeout=45, connect_fn=None, session_open=None, clock=time.time):
        self.session, self.subs, self.imap, self.on_tick = session, subscriptions, instrument_map, on_tick
        self.before_connect = before_connect
        self.stale_seconds, self.signal_stale_seconds = stale_seconds, float(signal_stale_seconds)
        self.ping_interval = float(ping_interval)
        self.pong_timeout = max(1.0, float(pong_timeout))
        self._pong_event = asyncio.Event()
        self.first_packet_timeout = max(10.0, float(first_packet_timeout))
        self._connect = connect_fn or _default_connect
        self._session_open = session_open or _session_open
        self._clock = clock
        self.queue = asyncio.Queue(maxsize=queue_size)
        self.running = self.connected = self.authenticated = self.repairing = False
        self.needs_resync = False
        self.subscribed_at = self.last_packet_at = self.last_tick_at = self.last_pong_at = None
        self.last_valid_packet_at = None
        self.last_live_tick_at = None
        self.last_seen, self.latest, self._seq = {}, {}, {}
        self.market_status, self.last_market_info_at = {}, None
        self.last_initial_snapshot_at = None
        self.last_error = None
        self.last_error_stage = None
        self.last_handshake_status = None
        self.heartbeat_failures = 0
        self.reconnect_count = self.connection_attempts = 0
        self.received_packets = self.received_ticks = self.received_live_ticks = 0
        self.received_live_packets = self.received_initial_packets = self.received_market_info_packets = 0
        self.invalid_packets = self.duplicate_ticks = self.out_of_order_ticks = self.sequence_gaps = 0
        self.stale_event_ticks = self.stale_signal_ticks = self.blocked_market_ticks = 0
        self.repair_blocked_ticks = self.unmapped_ticks = self.queue_overflows = 0
        self.queue_high_water = 0
        self.on_tick_errors = 0
        self._ws = None

    # ---- health surface -------------------------------------------------
    @property
    def market_closed(self): return not self._session_open()
    @property
    def market_active(self): return self._session_open()
    def instrument_market_open(self, key): return self._session_open()
    def tick_age_seconds(self, now=None):
        return None if self.last_live_tick_at is None else max(0.0, (now or self._clock()) - self.last_live_tick_at)
    def packet_age_seconds(self, now=None):
        return None if self.last_packet_at is None else max(0.0, (now or self._clock()) - self.last_packet_at)
    def pong_age_seconds(self, now=None):
        return None if self.last_pong_at is None else max(0.0, (now or self._clock()) - self.last_pong_at)
    def valid_packet_age_seconds(self, now=None):
        return None if self.last_valid_packet_at is None else max(0.0, (now or self._clock()) - self.last_valid_packet_at)

    def feed_fresh(self, now=None):
        if self.repairing or self.needs_resync or not self.connected or not self.authenticated or self.subscribed_at is None:
            return False
        if self.market_closed:
            return True
        age = self.tick_age_seconds(now)
        return age is not None and age <= self.stale_seconds

    @property
    def keys(self):
        return self.subscribed_keys()

    def eligible_keys(self): return list(self.subscribed_keys()) if self.market_active else []
    def unclassified_keys(self): return []
    def subscribed_keys(self):
        return [k for p in self.subs.active if (k := self.imap.key_for(*p))]
    def stale_keys(self):
        if self.market_closed:
            return []
        now = self._clock()
        return [k for k in self.eligible_keys() if now - self.last_seen.get(k, 0) > self.stale_seconds]

    def stop(self):
        self.running = False
        ws = self._ws
        if ws is not None:
            try:
                asyncio.get_running_loop().create_task(self._safe_close(ws))
            except RuntimeError:
                # The run task's cancellation / async context manager still closes it.
                pass

    async def _safe_close(self, ws=None):
        target = ws or self._ws
        if target is None:
            return
        try:
            await target.close()
        except Exception:
            pass

    async def credentials_updated(self):
        self.session.invalidate()
        await self._safe_close(self._ws)

    # ---- frame handling (never blocks on strategy work) ------------------
    def handle_frame(self, frame):
        now = self._clock()
        if isinstance(frame, str):
            if frame.strip().lower() == "pong":
                self.last_pong_at = now
                self._pong_event.set()
                return
            try:
                msg = json.loads(frame)
            except ValueError:
                self.invalid_packets += 1
                return
            self.last_error = str(msg)[:200]
            if any(h in self.last_error.lower() for h in AUTH_HINTS):
                self.authenticated = False
                self.session.invalidate()
                self.needs_resync = True
            log.warning("Angel feed text message: %s", self.last_error)
            return
        self.last_packet_at = now
        self.received_packets += 1
        try:
            p = parse_packet(frame)
        except (PacketError, UnicodeDecodeError, ValueError):
            self.invalid_packets += 1
            return
        key = self.imap.key_for(p.exchange_type, p.token)
        if key is None:
            self.unmapped_ticks += 1
            return
        self.received_ticks += 1
        self.received_live_packets += 1
        ev = p.exchange_ts_ms / 1000.0
        age = now - ev
        if age > self.stale_seconds or age < -5:
            self.stale_event_ticks += 1
            return
        # Count valid mapped exchange packets separately from raw binary frames.
        # This prevents malformed/unmapped traffic from keeping a dead feed alive.
        self.last_valid_packet_at = now
        if age > self.signal_stale_seconds:
            self.stale_signal_ticks += 1
            return
        last = self._seq.get(key)
        ident = (p.sequence, p.exchange_ts_ms, p.ltp, p.day_volume)
        if last is not None:
            if ident == last[1]:
                self.duplicate_ticks += 1
                return
            if p.exchange_ts_ms < last[2] or (p.sequence < last[0] and p.exchange_ts_ms <= last[2]):
                self.out_of_order_ticks += 1
                return
            if p.sequence > last[0] + 1:
                self.sequence_gaps += 1  # informational only; never gates signals
        self._seq[key] = (p.sequence, ident, p.exchange_ts_ms)
        if self.repairing:
            self.repair_blocked_ticks += 1
            return
        if self.needs_resync:
            return
        tick = Tick(key, p.exchange_time, p.ltp, p.day_volume, p.last_qty)
        self.last_seen[key] = self.last_live_tick_at = self.last_tick_at = now
        self.received_live_ticks += 1
        try:
            self.queue.put_nowait(tick)
        except asyncio.QueueFull:
            self.queue_overflows += 1
            self.needs_resync = True
            log.error("Angel tick queue overflow; forcing resync (overflows=%d)", self.queue_overflows)
            return
        self.queue_high_water = max(self.queue_high_water, self.queue.qsize())

    async def _consume(self):
        while True:
            tick = await self.queue.get()
            try:
                await self.on_tick(tick)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.on_tick_errors += 1
                log.error("on_tick failed: %s", type(exc).__name__)

    async def _drain(self):
        while not self.queue.empty():
            self.queue.get_nowait()

    async def _heartbeat(self, ws):
        """Send SmartAPI's application-level ping and require its text pong."""
        while True:
            await asyncio.sleep(self.ping_interval)
            self._pong_event.clear()
            try:
                await ws.send("ping")
                await asyncio.wait_for(self._pong_event.wait(), timeout=self.pong_timeout)
            except asyncio.TimeoutError:
                self.heartbeat_failures += 1
                log.warning("Angel heartbeat timeout; no pong within %.1fs; closing socket", self.pong_timeout)
                await ws.close()
                return
            except Exception as exc:
                log.warning("Angel heartbeat send failed; error_type=%s", type(exc).__name__)
                await ws.close()
                return

    async def _watchdog(self, ws):
        """Recycle sockets that connect but never deliver a packet or go stale."""
        while True:
            await asyncio.sleep(1)
            if self.needs_resync:
                log.warning("Angel feed resync requested; closing socket")
                await ws.close()
                return
            if not self.market_active:
                continue
            now = self._clock()
            # Watch valid, mapped exchange packets rather than raw binary frames.
            # Malformed or unmapped traffic must not satisfy the first-packet gate.
            valid_age = (
                None if self.last_valid_packet_at is None
                else max(0.0, now - self.last_valid_packet_at)
            )
            if valid_age is None:
                subscribed_at = self.subscribed_at or now
                if now - subscribed_at > self.first_packet_timeout:
                    log.warning(
                        "Angel feed produced no valid mapped packets after subscription; timeout=%.1fs",
                        self.first_packet_timeout,
                    )
                    await ws.close()
                    return
            elif valid_age > self.stale_seconds * 2:
                log.warning("Angel valid packet stream stale; age=%.1fs; closing socket", valid_age)
                await ws.close()
                return

    async def _sync_subscriptions(self, ws):
        sub, unsub = self.subs.reconcile()
        for m in self.subs.messages(unsub, 0) + self.subs.messages(sub, 1):
            await ws.send(json.dumps(m))
        self.subs.mark_sent(sub, unsub)

    async def apply_subscription_changes(self):
        """Live subscribe/unsubscribe on the current socket, no reconnect."""
        if self._ws is not None and self.connected:
            await self._sync_subscriptions(self._ws)

    # ---- main loop -------------------------------------------------------
    async def run(self):
        self.running = True
        delay = 1.0
        consumer = asyncio.create_task(self._consume(), name="angel-tick-consumer")
        try:
            while self.running:
                started = None
                retry_floor = 0
                stage = "authentication"
                self.connection_attempts += 1
                try:
                    await self.session.ensure()
                    self.authenticated = True
                    stage = "websocket_handshake"
                    async with self._connect(WS_URL, self.session.ws_headers()) as ws:
                        started = time.monotonic()
                        self._ws = ws
                        self.last_handshake_status = 101
                        self.last_error_stage = None
                        if self.connection_attempts > 1:
                            self.reconnect_count += 1
                        self.connected = True
                        self.subs.reset_active()
                        await self._drain()
                        self._seq.clear(); self.last_seen.clear()
                        self.last_live_tick_at = self.last_tick_at = self.last_packet_at = None
                        self.last_valid_packet_at = None
                        self.last_pong_at = self._clock()
                        self._pong_event.clear()
                        stage = "subscription"
                        await self._sync_subscriptions(ws)
                        self.subscribed_at = self._clock()
                        log.info("Angel WebSocket connected: attempt=%d desired_tokens=%d active_tokens=%d",
                                 self.connection_attempts, len(self.subs.desired), len(self.subs.active))
                        gate = self.needs_resync or self.connection_attempts > 1
                        self.needs_resync = False
                        helpers = [asyncio.create_task(self._heartbeat(ws)), asyncio.create_task(self._watchdog(ws))]
                        repair = None
                        if self.before_connect is not None and gate:
                            self.repairing = True
                            repair = asyncio.create_task(self.before_connect())
                        try:
                            stage = "receive"
                            async for frame in ws:
                                if repair is not None and repair.done():
                                    await repair
                                    repair = None
                                    self.repairing = False
                                    self.last_live_tick_at = self.last_tick_at = None
                                    self.last_seen.clear()
                                self.handle_frame(frame)
                                if not self.running:
                                    break
                        finally:
                            for t in helpers + ([repair] if repair else []):
                                if not t.done():
                                    t.cancel()
                            await asyncio.gather(*helpers, *( [repair] if repair else []), return_exceptions=True)
                            self.repairing = False
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.last_error = type(exc).__name__
                    self.last_error_stage = stage
                    response = getattr(exc, "response", None)
                    self.last_handshake_status = getattr(response, "status_code", getattr(exc, "status_code", None))
                    text = str(exc).lower()
                    if any(h in text for h in ("401", "403", "unauthor", "login failed")):
                        self.session.invalidate()
                        retry_floor = 30
                    log.error("Angel feed connection failed; error_type=%s", type(exc).__name__)
                finally:
                    self.connected = False
                    self._ws = None
                    self.subs.reset_active()
                    if started is not None and time.monotonic() - started >= 30:
                        delay = 1.0
                if self.running:
                    wait = max(delay, retry_floor)
                    await asyncio.sleep(wait + random.random() * min(wait * 0.25, 5))
                    delay = min(delay * 2, 60)
        finally:
            consumer.cancel()
            await asyncio.gather(consumer, return_exceptions=True)

    def status(self):
        return {
            "ws_connected": self.connected, "ws_authenticated": self.authenticated,
            "active_provider": "angel", "last_tick_age_sec": self.tick_age_seconds(),
            "last_pong_age_sec": self.pong_age_seconds(), "subscribed_tokens": len(self.subs.active),
            "ticks_received": self.received_ticks, "live_ticks_received": self.received_live_ticks,
            "live_packets_received": self.received_live_packets,
            "last_packet_age_sec": self.packet_age_seconds(),
            "last_valid_packet_age_sec": self.valid_packet_age_seconds(),
            "last_error_stage": self.last_error_stage,
            "last_handshake_status": self.last_handshake_status,
            "last_error_type": self.last_error,
            "heartbeat_failures": self.heartbeat_failures,
            "invalid_packets": self.invalid_packets, "unmapped_ticks": self.unmapped_ticks,
            "stale_event_ticks": self.stale_event_ticks, "stale_signal_ticks": self.stale_signal_ticks,
            "duplicate_ticks": self.duplicate_ticks, "out_of_order_ticks": self.out_of_order_ticks,
            "sequence_gaps": self.sequence_gaps, "reconnect_count": self.reconnect_count,
            "connection_attempts": self.connection_attempts,
            "queue_depth": self.queue.qsize(), "queue_high_water": self.queue_high_water,
            "queue_overflows": self.queue_overflows, "on_tick_errors": self.on_tick_errors,
            "needs_resync": self.needs_resync, "repairing": self.repairing,
        }
