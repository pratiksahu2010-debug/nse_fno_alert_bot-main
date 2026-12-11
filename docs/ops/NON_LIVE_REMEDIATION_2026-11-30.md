# Non-live remediation and operations checklist — 2026-11-30

## Scope and safety

This checklist covers repository, deployment configuration, database safety, monitoring, and operational preparation. It explicitly excludes live Upstox feed validation, live Telegram delivery, paper-market soak, and strategy performance approval.

Hard invariants:
- Signal-only: no order placement, modification, cancellation, or execution.
- Upstox is the only broker/data provider; do not add Dhan failover.
- Keep `ENABLE_SIGNAL_SUITE=false` until out-of-sample and paper-session review is complete.
- Preserve production Neon data. Do not run migrations, restore snapshots over production, or alter production tables as part of this checklist.
- Do not merge this branch or deploy to Render without a separate explicit release approval. Render auto-deploys commits to `main`.

## Verified current state

- Repository `main` is at merge commit `8cc025ece7daf55a5f5beb4e637d70ca3c8ad811` (PR #40).
- PR #40 head CI passed 240 tests and Python compile checks; this is not proof of a passing workflow on the merge commit.
- Render service `srv-dc5flps9v7es73adha60` is configured on `main`, auto-deploy enabled, one Free instance in Singapore.
- Render build command: `pip install -r requirements.txt`.
- Render start command: `uvicorn app.main:app --host 0.0.0.0 --port $PORT`.
- Repository `render.yaml` declares `healthCheckPath: /live`, but the live Render service metadata reports an empty health-check path. The dashboard setting and Blueprint file are therefore inconsistent.
- Current live deployment is `dep-dc62edoae00c73fav86g`, commit `8cc025ece7daf55a5f5beb4e637d70ca3c8ad811`.
- The app logs showed startup and runtime initialization, followed by a WebSocket disconnect and graceful shutdown around 15 minutes later. The evidence is consistent with Free-instance idle suspension but does not prove the cause.
- Neon production migrations 1–7 were reconciled previously under explicit approval. Preserve the approved pre-migration snapshot and do not downgrade these migrations.

## Non-live actions that can be completed in the repository

- Keep `/live` as the Render liveness endpoint; it must remain independent of database, broker, Telegram, and market readiness.
- Keep `/ready` as dependency-aware readiness. A temporary broker/feed outage should not be confused with a process crash.
- Keep `/health` and `/status` diagnostic; avoid exposing credentials, connection strings, or raw provider responses.
- Keep the complete instrument-universe bootstrap fail-closed. The checked-in `config/nse_fno_universe.json` is intentionally only a two-index placeholder and must never be treated as a valid 220-instrument production universe.
- Keep the eligibility source file reviewed and versioned separately from the Upstox instrument master. The instrument master is a symbol/token catalogue, not proof of NSE F&O eligibility.
- Keep Telegram delivery on the persistent, fenced outbox. Exactly-once delivery cannot be guaranteed across the Telegram/Postgres boundary; alert IDs and attempt audit records must remain available for reconciliation.
- Keep option-chain enrichment best-effort and clearly labelled as quote context only. Underlying Entry/SL/TP levels must never be presented as option-premium levels.
- Keep the seven-module Signal Suite opt-in. Do not enable it merely because CI passes.

## External operations still required (not executable safely from this repository session)

### Render availability and health check

1. In the Render dashboard, set the service health-check path to `/live` to match `render.yaml`.
2. Keep `/ready` out of Render's liveness health-check field; monitor it separately because it intentionally returns not-ready while dependencies are unavailable.
3. The service is currently on the Free plan. A continuously connected market-data WebSocket cannot be relied on while the service is eligible for idle suspension. An always-on paid instance is required for continuous operation. This is a billing/plan decision and must be approved by the account owner; do not silently upgrade it.
4. After the owner changes the setting/plan, verify `/live`, `/health`, `/ready`, and `/status` from outside Render and confirm automatic recovery after a controlled restart.

### Neon safety and restore rehearsal

1. Keep the production branch untouched.
2. Perform any restore rehearsal only into a new isolated staging branch from a named snapshot; never finalize a restore over the production branch.
3. Compare migration ledger/checksums, table row counts, foreign-key integrity, ID/sequence defaults, and the six existing signal/alert table counts before and after the rehearsal.
4. Delete the temporary staging branch only after retaining the test evidence and only with owner approval.

### Secrets and integrations

1. Set `DATABASE_URL`, `UPSTOX_ACCESS_TOKEN`, `TELEGRAM_BOT_TOKEN`, and `TELEGRAM_CHAT_ID` only in Render's secret environment.
2. Never place credentials in Git, issue comments, CI logs, fixtures, or health responses.
3. Verify the Upstox Analytics token is valid and the complete 218-stock + 2-index universe bootstrap succeeds before considering runtime readiness.
4. Verify Telegram using a dedicated staging bot/chat, not the production alert channel.

## Explicitly deferred live-market gates

- Sanitized authenticated Upstox V3 packet capture and protocol verification.
- Actual market-open tick freshness, market-state classification, instrument coverage, and reconnect/candle-gap repair.
- Live option-contract/chain entitlement and quote validation.
- Telegram staging delivery, retry, duplicate-risk, and shutdown tests.
- Paper/replay soak and out-of-sample strategy validation.
- Any decision to enable the seven-module suite or production alerts.

## Release decision

**Not production-ready.** Repository-level CI is useful evidence, but it cannot replace the paid always-on hosting decision, Render dashboard health-check reconciliation, a staging restore rehearsal, authorized credentials, live feed checks, Telegram staging delivery, or paper-market validation.

No production Render setting, deployment, restart, Neon schema, or production data was changed by this checklist.
