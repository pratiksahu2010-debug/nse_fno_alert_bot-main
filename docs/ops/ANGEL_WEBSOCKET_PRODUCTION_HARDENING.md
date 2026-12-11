# Angel One WebSocket production hardening

Date: 2026-12-11

## Scope and safety

This change hardens the existing single-connection Angel One SmartWebSocketV2 path. It does not change signal logic, entry filters, risk rules, alert semantics, or order behavior. The bot remains alert-only; no order endpoints are added. No production Render service, credentials, Neon data, or live broker connection is touched by this patch.

## Official protocol and capacity checks

Reviewed the provider and library documentation:

- Angel One SmartAPI WebSocket Streaming 2.0: `wss://smartapisocket.angelone.in/smart-stream`; one client code may have up to three concurrent WebSocket connections; token subscription quota is 1,000 per WebSocket session; subscribe/unsubscribe can be performed on the open socket; heartbeat text message `ping` is required every 30 seconds and answered with `pong`.
  - https://smartapi.angelone.in/docs/Edis/
  - https://smartapi.angelbroking.com/docs/WebSocket2
- Angel One rate-limit table lists historical candle requests at 3 requests/second, 180/minute and 5,000/hour; quote endpoint at 10/second, 500/minute and 5,000/hour. These are account/client-code limits, not per-process guarantees.
  - https://smartapi.angelbroking.com/docs/Orders
- Upstox Market Data Feed V3 (the retained rollback path) uses Protobuf and binary subscription requests; normal accounts allow two connections, with LTPC up to 5,000 keys, Full up to 2,000 keys, and combined subscriptions subject to the lower combined caps. Upstox sends market status first, then a snapshot, then live updates; its heartbeat is WebSocket ping/pong.
  - https://upstox.com/developer/api-documentation/v3/get-market-data-feed/
  - https://upstox.com/developer/api-documentation/rate-limiting/
- Python websockets client supports explicit connection/open/close timeouts, ping configuration, bounded receive queues, and exponential reconnect delays. Angel's application-level text heartbeat is kept separate from WebSocket control-frame pings.
  - https://websockets.readthedocs.io/en/stable/reference/asyncio/client.html

The current Angel subscription manager requests one Quote mode per mapped token and enforces the configured 1,000-token ceiling. The current runtime maps 218 stocks plus two index spot references and two current-month index futures; this is below the documented Angel per-session token quota. The code uses one socket, not three.

## Changes in this patch

1. **Valid-packet watchdog.** Previously the first-packet watchdog observed any binary frame. A malformed or unmapped binary stream could keep that watchdog satisfied even though no valid instrument packet reached the application. The watchdog now observes valid, mapped, timestamp-plausible packets and closes/reconnects when none arrive within the configured first-packet timeout or when that stream goes stale.
2. **Heartbeat deadline.** Previously the client sent `ping` every 30 seconds but only checked pong age on a much slower rolling threshold. It now requires a text `pong` within a bounded timeout after each application-level ping; otherwise it closes the socket and enters the existing jittered reconnect/repair path.
3. **Authentication errors.** Authentication-like text errors mark the feed unhealthy and request resynchronization instead of leaving an apparently connected but unusable socket running.
4. **Lifecycle and telemetry.** Close scheduling uses the currently running event loop safely. Status and readiness now include handshake status, failure stage/type, valid-packet age and heartbeat failures; a successful connection logs only counts, never tokens or credentials.
5. **First-packet and pong timeout wiring.** Runtime exposes `ANGEL_FIRST_PACKET_TIMEOUT_SECONDS` (default 45s, allowed 10–300s) and `ANGEL_PONG_TIMEOUT_SECONDS` (default 10s, allowed 3–20s) through validated settings. The SmartAPI application ping interval remains 30 seconds per provider documentation.
6. **Historical API headroom.** The shared Angel candle request spacing is moved from 0.4s to 0.9s (about 1.11 requests/second or 4,000/hour if sustained), leaving headroom below the documented 3/sec, 180/min and 5,000/hour limits. Every retry still passes through the same throttle. This is deliberately conservative; it may lengthen a 220-instrument cold warmup. Quote pacing is unchanged.

## Local verification required

Run in CI or an isolated development environment:

```bash
pytest -q tests/unit/test_angel_feed.py tests/unit/test_angel_rest.py
python -m compileall -q app tests
pytest -q
```

New regression cases cover:
- a socket receiving malformed raw binary frames but no valid mapped packets;
- missing SmartAPI `pong` after the application-level heartbeat;
- successful SmartAPI text `pong` handling.

These tests are mocked and must not call Angel One, Upstox, Render, Telegram or Neon.

## Production acceptance checklist (manual, user-authorized staging only)

Do not test against the production account/service as part of CI. In a staging service and authorized market-data account:

1. Confirm one WebSocket connection only, successful handshake, subscription count below 1,000 and no duplicate token-mode subscriptions.
2. Observe first valid mapped packet after subscription; confirm per-key timestamps and the feed's tick freshness.
3. Confirm application-level `ping` every 30 seconds and corresponding `pong`; deliberately suppress pong in a mock test and confirm close/reconnect.
4. Inject malformed, unknown-token, duplicate, out-of-order and stale packets; confirm they are counted and never reach strategy callbacks.
5. Force disconnect and queue overflow; confirm bounded jittered reconnect, completed-candle gap repair before accepting new strategy ticks, and no historical replay into signal evaluation.
6. Soak through a full paper session; record connection attempts, reconnect count, first-packet latency, tick age, per-instrument stale count, queue high-water/overflow, callback errors, CPU and memory.
7. Verify `/health`, `/ready`, `/status` distinguish socket-connected from valid/fresh instrument data and show the provider failure stage without exposing credentials.
8. Confirm zero broker order requests and no duplicate/historical Telegram alerts.

## Known external blocker

The Render logs observed on 2026-12-11 show Angel historical candle requests failing with HTTP 403 despite successful login. This WebSocket patch cannot establish why that REST endpoint returns 403. Do not assume the cause is rate limiting: permission, API entitlement, IP policy, account configuration, and broker-side rejection remain possible. The new 0.9s pacing reduces hourly request pressure but does not fix a permission denial. Capture only sanitized status/body metadata in an authorized staging test before deciding the cause.

## Release decision

Code-level hardening and mocked regression tests are proposed in a review branch. This is not evidence of live Angel connectivity or production readiness. Keep production deployment and secrets unchanged until CI passes and the staging acceptance checklist is completed.
