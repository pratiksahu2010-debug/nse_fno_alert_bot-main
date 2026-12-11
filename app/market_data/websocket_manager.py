import asyncio
import json
import logging
import random
import re
import time
import uuid
from urllib.parse import urlsplit

import websockets

log = logging.getLogger(__name__)


def _handshake_diagnostics(response):
    """Return non-secret metadata that helps identify who rejected a WS handshake."""
    headers = getattr(response, "headers", {}) or {}
    return (
        getattr(response, "status_code", "unknown"),
        headers.get("x-request-id") or headers.get("x-correlation-id") or "unavailable",
        headers.get("server") or "unavailable",
        headers.get("via") or "unavailable",
    )


def _safe_handshake_metadata(response):
    """Expose only allowlisted response metadata; never log bodies or signed URLs."""
    if response is None:
        return "response_metadata=unavailable"
    headers = getattr(response, "headers", {}) or {}
    body = getattr(response, "body", None)
    if body is None:
        body = getattr(response, "content", b"")
    try:
        body_bytes = len(body or b"")
    except TypeError:
        body_bytes = 0
    content_type = headers.get("content-type", "unavailable")
    retry_after = headers.get("retry-after", "unavailable")
    # Header values are truncated and restricted to printable characters.
    content_type = re.sub(r"[^A-Za-z0-9_./;= +,-]", "?", str(content_type))[:100]
    retry_after = re.sub(r"[^A-Za-z0-9_.:+-]", "?", str(retry_after))[:40]
    return f"content_type={content_type}; body_bytes={body_bytes}; retry_after={retry_after}"


def _validate_authorized_websocket_url(url):
    """Reject malformed or non-TLS feed URLs without ever echoing the signed URL."""
    if not isinstance(url, str) or not url or len(url) > 8192:
        raise ValueError("Upstox authorize response contained an invalid feed URL")
    try:
        parsed = urlsplit(url)
        valid = (
            parsed.scheme == "wss"
            and bool(parsed.hostname)
            and parsed.username is None
            and parsed.password is None
            and not parsed.fragment
        )
    except ValueError:
        valid = False
    if not valid:
        raise ValueError("Upstox authorize response contained an invalid feed URL")
    return url


class WebsocketManager:
    """Upstox V3 stream with explicit transport, snapshot and live-feed state."""
    ACTIVE_MARKET_STATES = {"NORMAL_OPEN"}
    # Upstox index instruments use NSE_INDEX, but market_info may publish
    # the cash-market session under NSE_EQ only. Never infer an open state:
    # inherit only an explicit NSE_EQ state, including conservative CAS blocks.
    SEGMENT_STATUS_FALLBACKS = {"NSE_INDEX": "NSE_EQ"}

    def __init__(self, client, keys, decoder, on_tick, mode="full", stale_seconds=90, batch_size=500, before_connect=None, signal_stale_seconds=5, on_snapshot=None):
        self.client = client
        self.keys = list(dict.fromkeys(keys))
        self.decoder = decoder
        self.on_tick = on_tick
        self.mode = mode
        self.stale_seconds = stale_seconds
        self.signal_stale_seconds = max(1, float(signal_stale_seconds))
        self.on_snapshot = on_snapshot
        self.stale_signal_ticks = 0
        self.batch_size = batch_size
        self.last_seen = {}
        self.snapshot_seen = {}
        self.running = False
        self.connected = False
        self.subscribed_at = None
        self.last_packet_at = None
        self.last_market_info_at = None
        self.last_initial_snapshot_at = None
        self.last_live_packet_at = None
        self.last_live_tick_at = None
        self.last_tick_at = None
        self.market_status = {}
        self.cas_market_status = {}
        self.pre_open_session_status = {}
        self.received_packets = 0
        self.received_initial_packets = 0
        self.received_live_packets = 0
        self.received_market_info_packets = 0
        self.received_ticks = 0
        self.received_live_ticks = 0
        self.blocked_market_ticks = 0
        self.stale_event_ticks = 0
        self.repairing = False
        self.repair_blocked_ticks = 0
        self.reconnect_count = 0
        self.connection_attempts = 0
        self.decode_errors = 0
        self.last_error_stage = None
        self.last_handshake_status = None
        self.before_connect = before_connect
        self._retry_event = asyncio.Event()
        self._active_socket = None

    async def credentials_updated(self):
        """Wake a backoff wait and recycle the socket after an OAuth token rotation."""
        self._retry_event.set()
        socket = self._active_socket
        if socket is not None:
            try:
                await socket.close(code=1000, reason="Upstox credentials updated")
            except Exception as exc:
                log.warning("Could not close old Upstox socket after token rotation (%s)", type(exc).__name__)

    async def _wait_before_retry(self, delay):
        """Use bounded backoff, but let a newly authenticated token reconnect immediately."""
        if self._retry_event.is_set():
            self._retry_event.clear()
            return
        try:
            await asyncio.wait_for(self._retry_event.wait(), timeout=max(0.0, delay))
        except asyncio.TimeoutError:
            pass
        finally:
            self._retry_event.clear()

    async def _subscribe(self, ws):
        for i in range(0, len(self.keys), self.batch_size):
            msg = {"guid": str(uuid.uuid4()), "method": "sub", "data": {"mode": self.mode, "instrumentKeys": self.keys[i:i + self.batch_size]}}
            await ws.send(json.dumps(msg).encode())

    async def _handle_payload(self, payload):
        """Record protocol lifecycle separately from decoded instrument ticks."""
        if isinstance(payload, str):
            log.warning("Ignoring unexpected text frame from V3 feed")
            return
        received_at = time.time()
        self.last_packet_at = received_at
        self.received_packets += 1
        try:
            decoded = self.decoder(payload)
        except Exception as exc:
            # A malformed frame must not tear down an otherwise healthy socket.
            self.decode_errors += 1
            log.warning("Ignoring malformed Upstox V3 frame; error_type=%s", type(exc).__name__)
            return
        if isinstance(decoded, dict):
            packet_type = decoded.get("packet_type", "unknown")
            ticks = decoded.get("ticks", [])
            market_status = decoded.get("market_status", {})
            cas_market_status = decoded.get("cas_market_status", {})
            pre_open_session_status = decoded.get("pre_open_session_status", {})
        else:
            packet_type = "live_feed" if decoded else "unknown"
            ticks = decoded
            market_status = {}
            cas_market_status = {}
            pre_open_session_status = {}
        if not isinstance(ticks, (list, tuple)):
            self.decode_errors += 1
            log.warning("Ignoring Upstox V3 packet with invalid tick collection")
            return
        if not isinstance(market_status, dict):
            market_status = {}
        if not isinstance(cas_market_status, dict):
            cas_market_status = {}
        if not isinstance(pre_open_session_status, dict):
            pre_open_session_status = {}
        if packet_type == "market_info":
            self.received_market_info_packets += 1
            self.last_market_info_at = received_at
            self.market_status = dict(market_status or {})
            self.cas_market_status = dict(cas_market_status or {})
            self.pre_open_session_status = dict(pre_open_session_status or {})
            if self.received_market_info_packets == 1:
                log.info("Upstox V3 market_info received: segments=%s", self.market_status)
            return
        if packet_type == "initial_feed":
            self.received_initial_packets += 1
            self.last_initial_snapshot_at = received_at
            if self.received_initial_packets == 1:
                log.info("Upstox V3 initial snapshot received")
        elif packet_type == "live_feed":
            self.received_live_packets += 1
            self.last_live_packet_at = received_at
            if self.received_live_packets == 1:
                log.info("Upstox V3 first live_feed packet received")
        else:
            log.warning("Upstox V3 packet has unrecognized type: %s", packet_type)
            return
        if packet_type == "live_feed" and self.repairing:
            # Keep the socket reader draining frames during historical gap repair,
            # but do not let incomplete post-disconnect candles reach strategies.
            self.repair_blocked_ticks += len(ticks)
            return
        for tick in ticks:
            self.received_ticks += 1
            if packet_type == "initial_feed":
                self.snapshot_seen[tick.instrument_key] = received_at
                if self.on_snapshot is not None:
                    await self.on_snapshot(tick)
                continue
            # A packet arriving now is not necessarily a current market tick.
            # Use the exchange event timestamp as well as transport receipt time;
            # otherwise delayed/replayed ticks can refresh readiness and enter
            # candles as if they were live.
            event_time = getattr(tick, "timestamp", None)
            if event_time is not None:
                try:
                    event_age = received_at - event_time.timestamp()
                except (AttributeError, OSError, OverflowError, ValueError):
                    self.stale_event_ticks += 1
                    continue
                if event_age > self.stale_seconds or event_age < -5:
                    self.stale_event_ticks += 1
                    continue
                if event_age > self.signal_stale_seconds:
                    self.stale_signal_ticks += 1
                    continue
            self.last_seen[tick.instrument_key] = received_at
            self.last_live_tick_at = received_at
            self.last_tick_at = received_at
            self.received_live_ticks += 1
            if self.received_live_ticks == 1:
                log.info("Upstox V3 first live market tick received")
            # Only an explicitly NORMAL_OPEN segment may reach strategies.
            if self.instrument_market_open(tick.instrument_key):
                await self.on_tick(tick)
            else:
                self.blocked_market_ticks += 1


    @staticmethod
    def _safe_handshake_detail(response):
        """Extract allowlisted broker error fields without logging tokens or URLs."""
        body = getattr(response, "body", b"") or b""
        if isinstance(body, bytes):
            body = body.decode("utf-8", errors="replace")
        try:
            payload = json.loads(body)
        except (TypeError, ValueError):
            return "non-JSON rejection body"
        if not isinstance(payload, dict):
            return "non-object rejection body"
        details = []
        for key in ("error", "error_description", "message", "code", "status"):
            value = payload.get(key)
            if not isinstance(value, (str, int, float)):
                continue
            value = str(value)
            value = re.sub(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+", r"\1[redacted]", value)
            value = re.sub(
                r"(?i)(access[_-]?token|authorization|redirect[_-]?uri) *[:=] *[^&, ]+",
                lambda match: match.group(1) + "=[redacted]",
                value,
            )
            value = re.sub(r"wss?://\S+", "[redacted-url]", value)
            details.append(f"{key}={value[:180]}")
        return "; ".join(details) if details else "no allowlisted error fields"

    async def run(self):
        self.running = True
        delay = 1
        while self.running:
            connected_at = None
            stage = "authorize"
            retry_floor = 0
            try:
                # Upstox issues a fresh, one-use signed URL for every connection.
                auth = await self.client.authorize_market_feed()
                if not isinstance(auth, dict):
                    raise ValueError("Upstox authorize response was not an object")
                data = auth.get("data")
                if not isinstance(data, dict):
                    raise ValueError("Upstox authorize response did not contain feed data")
                url = data.get("authorized_redirect_uri") or data.get("authorizedRedirectUri")
                url = _validate_authorized_websocket_url(url)

                stage = "websocket_handshake"
                async with websockets.connect(
                    url,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=10,
                    max_size=8000000,
                    max_queue=32,
                    compression=None,
                    open_timeout=20,
                    # Signed, one-use broker URLs must not pass through ambient proxies.
                    proxy=None,
                ) as ws:
                    connected_at = time.monotonic()
                    self.connection_attempts += 1
                    if self.connection_attempts > 1:
                        self.reconnect_count += 1
                    self.connected = True
                    self._active_socket = ws
                    # OAuth may rotate while the one-use authorization URL is
                    # being consumed. Never subscribe using that superseded URL.
                    if self._retry_event.is_set():
                        await ws.close(code=1000, reason="credentials rotated during handshake")
                        raise RuntimeError("Upstox credentials rotated during websocket handshake")
                    self.last_error_stage = None
                    self.last_handshake_status = None
                    self.subscribed_at = None
                    self.last_packet_at = None
                    self.last_market_info_at = None
                    self.last_initial_snapshot_at = None
                    self.last_live_packet_at = None
                    self.last_live_tick_at = None
                    self.last_tick_at = None
                    self.market_status = {}
                    self.cas_market_status = {}
                    self.pre_open_session_status = {}
                    self.blocked_market_ticks = 0
                    self.last_seen.clear()
                    self.snapshot_seen.clear()
                    log.info(
                        "Upstox V3 websocket connected; sending subscriptions: instruments=%d mode=%s",
                        len(self.keys), self.mode,
                    )
                    stage = "subscription"
                    await self._subscribe(ws)
                    self.subscribed_at = time.time()
                    log.info("Upstox V3 subscription messages sent: instruments=%d", len(self.keys))
                    repair_task = None
                    if self.before_connect is not None and self.connection_attempts > 1:
                        self.repairing = True
                        self.repair_blocked_ticks = 0
                        repair_task = asyncio.create_task(
                            self.before_connect(), name="upstox-reconnect-candle-repair"
                        )
                        log.info("Upstox reconnect candle repair started after resubscription")
                    stage = "receive"
                    try:
                        async for payload in ws:
                            if repair_task is not None and repair_task.done():
                                await repair_task
                                repair_task = None
                                self.repairing = False
                                # Require a post-repair live update before readiness
                                # can become true; packets seen during repair were
                                # intentionally not used to build candles.
                                self.last_live_packet_at = None
                                self.last_live_tick_at = None
                                self.last_tick_at = None
                                self.last_seen.clear()
                                log.info(
                                    "Upstox reconnect repair completed; waiting for fresh post-repair ticks"
                                )
                            await self._handle_payload(payload)
                    finally:
                        if repair_task is not None:
                            if not repair_task.done():
                                repair_task.cancel()
                            await asyncio.gather(repair_task, return_exceptions=True)
                        self.repairing = False
            except asyncio.CancelledError:
                raise
            except websockets.exceptions.InvalidStatus as exc:
                response = getattr(exc, "response", None)
                status_code, request_id, server, via = _handshake_diagnostics(response)
                self.last_error_stage = "websocket_handshake"
                self.last_handshake_status = status_code
                detail = self._safe_handshake_detail(response)
                if status_code in (401, 403):
                    # Avoid hammering a broker edge with a known authorization denial.
                    retry_floor = 300
                log.error(
                    "Upstox V3 WebSocket handshake rejected (HTTP %s; request_id=%s; "
                    "server=%s; via=%s; %s; detail=%s). Verify feed authorization, "
                    "market-data entitlement and account connection limits.",
                    status_code, request_id, server, via,
                    _safe_handshake_metadata(response), detail,
                )
                retry_after = getattr(response, "headers", {}).get("retry-after") if response else None
                try:
                    if retry_after:
                        retry_floor = max(retry_floor, min(300, int(float(retry_after))))
                except (TypeError, ValueError):
                    pass
            except Exception as exc:
                self.last_error_stage = stage
                response = getattr(exc, "response", None)
                status_code = getattr(response, "status_code", None)
                if status_code in (401, 403):
                    retry_floor = 60
                    self.last_handshake_status = status_code
                # Do not log exception text here: HTTP/WebSocket exceptions can
                # contain the one-use signed URL or credential-bearing request data.
                log.error(
                    "Upstox V3 connection failed; stage=%s; error_type=%s; status=%s; %s",
                    stage, type(exc).__name__, status_code or "unavailable",
                    _safe_handshake_metadata(response),
                )
            finally:
                was_connected = self.connected
                self.connected = False
                if was_connected:
                    log.warning("Upstox V3 websocket transport disconnected")
                self._active_socket = None
                if connected_at is not None and time.monotonic() - connected_at >= 30:
                    delay = 1
            if self.running:
                delay = max(delay, retry_floor)
                await self._wait_before_retry(delay + random.random() * min(delay * 0.25, 5))
                delay = min(max(delay * 2, 1), 60)

    def _subscribed_segments(self):
        """Return only exchange segments represented by this websocket subscription."""
        segments = {
            str(key).split("|", 1)[0]
            for key in self.keys
            if "|" in str(key)
        }
        # Synthetic keys in isolated unit tests have no exchange prefix.
        return segments or set(self.market_status)

    def _status_segment(self, segment):
        """Use an explicit segment status first, then a conservative known fallback."""
        if segment in self.market_status:
            return segment
        return self.SEGMENT_STATUS_FALLBACKS.get(segment, segment)

    def _segment_auction_blocked(self, segment):
        """Honor CAS/pre-open blocks on either the instrument or fallback segment."""
        status_segment = self._status_segment(segment)
        return any(
            key in self.cas_market_status or key in self.pre_open_session_status
            for key in {segment, status_segment}
        )

    @property
    def market_closed(self):
        # Other Upstox segments (for example MCX) can remain open after NSE closes.
        # Readiness must follow the instruments this process actually subscribed to.
        non_trading = {"NORMAL_CLOSE", "CLOSING_START", "CLOSING_END"}
        segments = self._subscribed_segments()
        return bool(
            segments
            and all(
                self.market_status.get(self._status_segment(segment)) in non_trading
                for segment in segments
            )
        )

    @property
    def market_active(self):
        # Pre-open, closing, CAS and unknown states are not normal trading.
        return any(
            self.market_status.get(self._status_segment(segment)) == "NORMAL_OPEN"
            and not self._segment_auction_blocked(segment)
            for segment in self._subscribed_segments()
        )

    def instrument_market_open(self, instrument_key):
        """Fail closed unless this instrument's exchange segment is NORMAL_OPEN."""
        segment = str(instrument_key).split("|", 1)[0]
        status_segment = self._status_segment(segment)
        if self._segment_auction_blocked(segment):
            return False
        if status_segment in self.market_status:
            return self.market_status[status_segment] == "NORMAL_OPEN"
        # Synthetic keys used by isolated tests have no exchange prefix.
        return bool(self.market_active and "|" not in str(instrument_key))

    def stop(self):
        self.running = False

    def tick_age_seconds(self, now=None):
        if self.last_live_tick_at is None:
            return None
        return max(0.0, (time.time() if now is None else now) - self.last_live_tick_at)

    def packet_age_seconds(self, now=None):
        if self.last_packet_at is None:
            return None
        return max(0.0, (time.time() if now is None else now) - self.last_packet_at)

    def feed_fresh(self, now=None):
        """Require live updates in active sessions; accept a synchronized closed-market feed."""
        if self.repairing or not self.connected or self.subscribed_at is None:
            return False
        if self.market_closed:
            # Outside the subscribed segments' trading hours, market_info plus
            # completed historical warm-up is sufficient. Upstox may omit an
            # initial snapshot entirely when NSE is closed.
            return self.last_market_info_at is not None
        packet_age = self.packet_age_seconds(now)
        tick_age = self.tick_age_seconds(now)
        return bool(self.market_active and self.last_live_packet_at is not None and packet_age is not None and packet_age <= self.stale_seconds and tick_age is not None and tick_age <= self.stale_seconds)

    def eligible_keys(self):
        """Instrument keys whose exchange segment is explicitly NORMAL_OPEN."""
        return [key for key in self.keys if self.instrument_market_open(key)]

    def unclassified_keys(self):
        """Subscribed instruments whose exchange segment has no known market state."""
        unknown = []
        for key in self.keys:
            value = str(key)
            if "|" in value:
                segment = value.split("|", 1)[0]
                if self._status_segment(segment) not in self.market_status:
                    unknown.append(key)
            elif not self.market_status:
                unknown.append(key)
        return unknown

    def stale_keys(self):
        if self.market_closed:
            return []
        now = time.time()
        return [
            key for key in self.eligible_keys()
            if now - self.last_seen.get(key, 0) > self.stale_seconds
        ]
