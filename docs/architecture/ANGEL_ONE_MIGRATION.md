# Angel One WebSocket migration: audit and status (2026-12-11)

## Audit findings: repo differs from the master prompt
- Repo audited: `nse_fno_alert_bot-main` (Upstox V3 protobuf feed, Dhan decoder present, event-sourced DB, Render Free).
- Prompt assumes `nse_upstox_signal_bot-main`, 150 stocks and four engines (Normal, Strict, Hybrid PUT, Hybrid CALL/PUT).
- This repo has **218 F&O stocks + NIFTY/BANKNIFTY** and **two live engines** (Momentum Explosion, Hybrid CALL/PUT, which already covers CALL and PUT). No Normal or Strict engine exists here, and ORB is non-live. They were NOT invented; strategy code is untouched.
- Existing centralized pieces that already satisfy parts of the prompt: single `CandleBuilder` (1m/5m, IST, dedupe, out-of-order, watermark), `WebsocketManager` reconnect/backoff/jitter/repair gating, `gap_repair`, `/live /health /ready /status /ping`, Neon migrations, Telegram outbox.
- Tightly coupled to Upstox: `runtime.start/_warmup/_repair_after_reconnect`, option context, index futures resolution (all use `UpstoxClient`).

## Angel-only mode (MARKET_DATA_PROVIDER=angel, now the default)
- Live ticks: `angel/websocket_manager.py` (SmartWebSocketV2, Quote mode, one connection) -> existing `Tick` -> unchanged CandleBuilder/engines.
- Candles (warmup, session hydration, reconnect repair): `angel/client.py` `getCandleData`, returned in the Upstox row shape so `gap_repair` validation is unchanged. Throttled (~2.5 req/s) with bounded retry and one re-login on auth errors.
- Universe: `angel/universe.py` builds the 218 stocks + NIFTY/BANKNIFTY snapshot from Angel's scrip master (streamed and filtered; full file never held in memory) with keys `NSE_EQ|<token>`, `NSE_INDEX|<token>`, `NSE_FO|<token>` (index futures).
- Option context: contracts from the scrip master, quotes (bid/ask/volume/OI) from Angel's market quote API for +/-5 strikes around spot, fed to the unchanged selection logic. Momentum still requires a valid option quote, as before.
- Cold start: no initial snapshot exists, so the in-progress bar at startup is skipped; reconnect repair follows existing semantics. Overflow/stale/heartbeat loss -> reconnect + repair, feed unhealthy meanwhile.
- Rollback: `MARKET_DATA_PROVIDER=upstox` restores the previous path (code kept, untouched).
- render.yaml now lists Angel variables instead of Upstox ones (file change only; Render env not touched).

## Remaining (not done)
1. Not run against live Angel One. Unverified: exact REST candle/quote response fields, per-endpoint rate limits and history windows, exchange-timestamp semantics, option-quote depth fields, token/strike formats in the scrip master.
2. Existing test suite not executed here (no pytest/httpx/pydantic in sandbox). New tests: 13 mocked, passing.
3. Not built: provider failover/Dhan, `/market-status` `/engine-status` `/metrics`, DB persistence of feed events, Normal/Strict/Hybrid-PUT engines (absent from this repo).
4. Index spot has no volume; futures carry index volume as before.
