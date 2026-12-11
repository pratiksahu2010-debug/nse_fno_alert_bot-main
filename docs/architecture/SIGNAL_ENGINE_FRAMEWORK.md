# Signal engine framework

The live runtime uses an engine registry so strategy logic is independently
registered and can be enabled without coupling it to the Upstox feed, option
lookup, persistence, alert outbox, or trade-state storage.

## Current registration

- `MOMENTUM_EXPLOSION`: active. The existing Momentum Explosion strategy is
  wrapped by `app/engines/momentum_explosion.py` and evaluated on completed
  five-minute candles.
- `HYBRID_CALL_PUT`: wraps the existing paper-only Hybrid strategy in
  `app/engines/hybrid_call_put.py`. It is enabled by `ENABLE_HYBRID_ENGINE`
  together with at least one direction flag (`ENABLE_CALL` / `ENABLE_PUT`).

ORB/GAP and Signal Suite remain outside the live engine registry. Their
legacy implementation remains for compatibility and isolated backtests.

## Engine contract

Each engine exposes:

- `on_tick(tick, market_context)`
- `on_candle_close(candle, history, context)`
- `on_option_resolved(signal, contract)`
- `get_active_signals()`

Optional lifecycle hooks `mark_persisted(signal)` and
`mark_closed(signal_id)` let the runtime synchronize in-memory state only
after durable persistence and confirmed trade closure.

## Engine independence

Each engine evaluates its own strategy and returns its own module-tagged
candidate. Runtime routes each candidate through the matching persistence and
alert path. Hybrid stays paper-only and signal-only; it does not place orders.

## Shared signal arbitration

Both engines evaluate independently on the same completed 5-minute candle.
Before either candidate reaches persistence, `SignalArbiter` applies one
shared decision for that symbol:

- One candidate: allow it if no paper trade is already active for the symbol.
- Same-direction candidates: emit one confluence signal. Momentum Explosion is
  the primary owner when both engines agree; its entry, stop and target remain
  authoritative. Both engines' original proposals are retained in
  `metadata.engine_votes` for audit.
- Opposite-direction candidates: block both candidates for that candle.
- Any active trade for the symbol, regardless of originating engine, blocks
  another entry until the persisted trade reaches a terminal state.

The active-trade check reads persisted trade state, so the rule survives a
runtime restart. The live feed and candle pipeline remain single-worker and
serial; this is not a distributed multi-replica database lock. If the service
is ever scaled to multiple feed workers, the symbol lock must become a
transactional database/advisory lock before enabling that topology.

Hybrid exits now create their own Telegram outbox alert and notify the
Hybrid adapter's lifecycle hook after the close transaction commits.

## Adding another engine later

Implement the same hooks in a new module, give it a unique `engine_id`, add
its instance to `LiveRuntime.engine_manager`, and add focused rule and
signal-only safety tests. Do not modify the Momentum Explosion adapter to
contain the second strategy. The manager supports independent registration,
dispatch, option enrichment, and active-signal tracking.

## Safety and operations

- Upstox remains the only market-data provider.
- Engines create CALL/PUT signals only; there is no order-placement API.
- `PAPER_MODE` remains true by default.
- Historical candle hydration is context-only and is not replayed as alerts.
- `/ping` remains a 204 liveness endpoint with an empty response.
- No database migration or schema change is required for engine registration.
