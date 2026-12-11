import asyncio
import logging
import os
import json
import secrets
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse, Response, RedirectResponse

from .config import Settings
from .logging_config import configure_logging
from .database.connection import make_engine
from .database.migrator import verify_migrations
from .runtime import LiveRuntime
from .market_data.universe_bootstrap import refresh_fno_universe
from .market_data.upstox_auth import build_authorization_url, exchange_authorization_code
from .readiness import readiness_snapshot
from .startup_diagnostics import exception_location

settings = Settings()

# The optional local token cache survives ordinary process restarts on a persistent
# filesystem. Render Free filesystems are ephemeral; use /auth/upstox/login again
# after a redeploy/restart if the cache is absent. An environment token takes priority.
def _load_cached_upstox_token():
    if settings.upstox_access_token:
        return
    try:
        cached = json.loads(Path(settings.upstox_token_path).read_text(encoding="utf-8"))
        expires_at = datetime.fromisoformat(cached["expires_at"])
        if expires_at > datetime.now(ZoneInfo(settings.timezone)):
            settings.upstox_access_token = cached["access_token"]
    except (OSError, ValueError, KeyError, TypeError):
        return


def _save_upstox_token(token: str):
    now = datetime.now(ZoneInfo(settings.timezone))
    expiry = now.replace(hour=3, minute=30, second=0, microsecond=0)
    if expiry <= now:
        expiry += timedelta(days=1)
    path = Path(settings.upstox_token_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"access_token": token, "issued_at": now.isoformat(), "expires_at": expiry.isoformat()}), encoding="utf-8")
    try:
        path.chmod(0o600)
    except OSError:
        pass


_load_cached_upstox_token()
configure_logging(settings.log_level)
log = logging.getLogger(__name__)
try:
    engine = make_engine(settings.database_url)
except Exception as exc:
    # Keep HTTP liveness available even when database configuration is invalid.
    # Do not log the exception text: SQLAlchemy URLs may contain credentials.
    engine = None
    log.error(
        "Database engine configuration unavailable (%s); liveness remains available",
        type(exc).__name__,
    )

runtime = None
startup_task = None
startup_error = None
initializing = False


async def initialize_runtime():
    global runtime, startup_error, initializing
    # Never leave an older feed/client alive when rebuilding after token expiry.
    previous_runtime = runtime
    runtime = None
    if previous_runtime is not None:
        try:
            await previous_runtime.stop()
        except Exception as cleanup_exc:
            log.error("Previous runtime shutdown failed (%s)", type(cleanup_exc).__name__)
    if not settings.enable_live_runtime:
        startup_error = 'Live runtime disabled by ENABLE_LIVE_RUNTIME=false'
        log.warning(startup_error)
        return
    initializing = True
    startup_error = None
    candidate = None
    stage = "database configuration"
    try:
        if engine is None:
            raise RuntimeError(
                "DATABASE_URL is missing or invalid; runtime initialization skipped"
            )
        # Schema verification is read-only; apply migrations explicitly before deployment.
        stage = "database migration verification"
        await asyncio.to_thread(verify_migrations, engine)
        angel = getattr(settings, "market_data_provider", "upstox") == "angel"
        if angel:
            if not all((settings.angel_api_key, settings.angel_client_code,
                        settings.angel_password, settings.angel_totp_secret)):
                startup_error = ("Angel One credentials required: ANGEL_API_KEY, ANGEL_CLIENT_CODE, "
                                 "ANGEL_PASSWORD, ANGEL_TOTP_SECRET")
                log.warning(startup_error)
                return
        elif not settings.upstox_access_token:
            startup_error = "Upstox authentication required; open /auth/upstox/login"
            log.warning(startup_error)
            return
        # Build and validate the complete reviewed stock universe before starting signals.
        stage = "reviewed F&O universe refresh"
        if angel:
            from .market_data.angel.universe import refresh_fno_universe_angel
            snapshot = await refresh_fno_universe_angel(
                "config/fno_eligible_symbols.txt", settings.universe_path)
        else:
            snapshot = await refresh_fno_universe(
                settings.upstox_access_token,
                "config/fno_eligible_symbols.txt",
                settings.universe_path,
            )
        log.info(
            "Validated NSE F&O universe snapshot: %s (%d stocks + 2 indices)",
            snapshot["version"],
            snapshot["stock_count"],
        )
        stage = "live runtime construction"
        candidate = LiveRuntime(settings, engine)
        stage = "live runtime startup (index-futures resolution, candle warm-up, feed setup)"
        await candidate.start()
        runtime = candidate
        log.info("Live alert runtime initialized successfully")
    except Exception as exc:
        # Only source location is exposed; exception text and broker payloads may
        # contain credentials, request URLs, or account data.
        failure_location = exception_location(exc)
        startup_error = (
            "DATABASE_URL is missing or invalid; runtime initialization skipped"
            if engine is None
            else (
                f"Runtime initialization failed during {stage} "
                f"at {failure_location} ({type(exc).__name__})"
            )
        )
        log.error(
            "Live runtime initialization failed during %s at %s (%s); health will report degraded state",
            stage,
            failure_location,
            type(exc).__name__,
        )
        if candidate is not None:
            try:
                await candidate.stop()
            except Exception as cleanup_exc:
                log.error(
                    "Partially initialized runtime cleanup failed (%s)",
                    type(cleanup_exc).__name__,
                )
        runtime = None
    finally:
        initializing = False


@asynccontextmanager
async def lifespan(app):
    global startup_task, runtime
    # Bind the HTTP port immediately. Universe download and historical warm-up run in
    # the background so Render health checks do not wait on hundreds of broker requests.
    startup_task = asyncio.create_task(initialize_runtime(), name="runtime-initialization")
    yield
    if startup_task and not startup_task.done():
        startup_task.cancel()
        await asyncio.gather(startup_task, return_exceptions=True)
    if runtime:
        await runtime.stop()
        runtime = None


app = FastAPI(title="NSE F&O Alert Bot", version="2.3.0", lifespan=lifespan)
upstox_oauth_state = None


@app.get("/auth/upstox/login")
async def upstox_login():
    global upstox_oauth_state
    if not all((settings.upstox_api_key, settings.upstox_api_secret, settings.upstox_redirect_uri)):
        raise HTTPException(
            status_code=503,
            detail="Configure UPSTOX_API_KEY, UPSTOX_API_SECRET and UPSTOX_REDIRECT_URI",
        )
    upstox_oauth_state = secrets.token_urlsafe(32)
    return RedirectResponse(
        build_authorization_url(
            settings.upstox_api_key, settings.upstox_redirect_uri, upstox_oauth_state
        ),
        status_code=302,
    )


@app.get("/auth/upstox/callback")
async def upstox_callback(code: str = Query(default=""), state: str = Query(default=""), error: str = Query(default="")):
    global upstox_oauth_state, startup_task, startup_error
    if error:
        raise HTTPException(status_code=400, detail="Upstox authorization was not completed")
    if not upstox_oauth_state or not state or not secrets.compare_digest(state, upstox_oauth_state):
        raise HTTPException(status_code=400, detail="Invalid or expired OAuth state; restart at /auth/upstox/login")
    if not code:
        raise HTTPException(status_code=400, detail="Upstox authorization code is missing")
    upstox_oauth_state = None
    try:
        token = await exchange_authorization_code(
            settings.upstox_api_key,
            settings.upstox_api_secret,
            settings.upstox_redirect_uri,
            code,
        )
        _save_upstox_token(token)
        settings.upstox_access_token = token
    except Exception as exc:
        log.error("Upstox OAuth token exchange failed (%s)", type(exc).__name__)
        raise HTTPException(status_code=502, detail="Upstox token exchange failed; restart login") from None
    # If a runtime already exists, rotate its HTTP bearer token in place and
    # recycle its WebSocket so the next connection receives a fresh one-use URL.
    # This avoids leaving the old token/client alive beside a second runtime.
    runtime_reconnecting = False
    if runtime is not None and runtime.client is not None and runtime.running:
        runtime.client.set_access_token(token)
        if runtime.ws is not None:
            await runtime.ws.credentials_updated()
        startup_error = None
        runtime_reconnecting = True
    else:
        # Let an in-flight warm-up finish cleanly; if it initialized with the
        # previous token, rotate that client's bearer token below instead of
        # cancelling a partially constructed runtime.
        if startup_task is not None and not startup_task.done():
            await asyncio.gather(startup_task, return_exceptions=True)
        if runtime is not None and runtime.client is not None and runtime.running:
            runtime.client.set_access_token(token)
            if runtime.ws is not None:
                await runtime.ws.credentials_updated()
            startup_error = None
            runtime_reconnecting = True
        else:
            startup_task = asyncio.create_task(initialize_runtime(), name="runtime-initialization")
    return {
        "authenticated": True,
        "runtime_starting": not runtime_reconnecting,
        "runtime_reconnecting": runtime_reconnecting,
        "message": "New Upstox token initialized. Check /ready for feed readiness. Token expires at 03:30 IST.",
    }


@app.get("/health")
async def health():
    db = False
    try:
        if engine is not None:
            with engine.connect() as connection:
                connection.exec_driver_sql("SELECT 1")
            db = True
    except Exception:
        pass
    ws = runtime.ws if runtime else None
    feed = bool(ws and ws.connected)
    feed_fresh = bool(ws and ws.feed_fresh())
    stale = ws.stale_keys() if ws else []
    eligible = ws.eligible_keys() if ws and hasattr(ws, "eligible_keys") else []
    unclassified = ws.unclassified_keys() if ws and hasattr(ws, "unclassified_keys") else []
    instrument_fresh = bool(
        ws and not unclassified and (
            ws.market_closed
            or (eligible and not stale)
        )
    )
    instrument_market_classified = bool(
        ws and not unclassified and (ws.market_closed or eligible)
    )
    telegram_delivery_enabled = bool(
        runtime is not None
        and getattr(runtime.settings, "enable_telegram_delivery", False)
    )
    telegram_configured = bool(
        runtime is not None
        and runtime.settings.telegram_bot_token
        and runtime.settings.telegram_chat_id
    )
    delivery_task = next(
        (task for task in runtime.tasks if task.get_name() == "telegram-outbox"),
        None,
    ) if runtime is not None else None
    telegram_worker_running = bool(
        delivery_task is not None and not delivery_task.done()
    )
    ready = bool(
        db and runtime is not None and runtime.running and feed_fresh
        and instrument_market_classified
        and (
            not telegram_delivery_enabled
            or (telegram_configured and telegram_worker_running)
        )
    )
    return {
        "ok": ready,
        "build_commit": os.getenv("RENDER_GIT_COMMIT"),
        "database": db,
        "runtime": bool(runtime is not None and runtime.running),
        "initializing": initializing,
        "startup_error": startup_error,
        "market_data_provider": getattr(settings, "market_data_provider", "upstox"),
        "upstox_token_configured": bool(settings.upstox_access_token),
        "feed_last_error_stage": getattr(ws, "last_error_stage", None) if ws else None,
        "feed_last_handshake_status": getattr(ws, "last_handshake_status", None) if ws else None,
        "feed_connected": feed,
        "feed_fresh": feed_fresh,
        "feed_tick_age_seconds": ws.tick_age_seconds() if ws else None,
        "feed_signal_stale_seconds": getattr(ws, "signal_stale_seconds", None) if ws else None,
        "feed_signal_tick_fresh": (
            None if ws is None or ws.market_closed else bool(
                ws.tick_age_seconds() is not None
                and ws.signal_stale_seconds is not None
                and ws.tick_age_seconds() <= ws.signal_stale_seconds
            )
        ),
        "feed_stale_signal_ticks": getattr(ws, "stale_signal_ticks", 0) if ws else 0,
        "feed_packet_age_seconds": ws.packet_age_seconds() if ws else None,
        "feed_valid_packet_age_seconds": (
            None if ws is None or getattr(ws, "last_valid_packet_at", None) is None
            else max(0.0, ws._clock() - ws.last_valid_packet_at)
        ),
        "feed_heartbeat_failures": getattr(ws, "heartbeat_failures", 0) if ws else 0,
        "feed_last_error_type": getattr(ws, "last_error", None) if ws else None,
        "feed_market_status": ws.market_status if ws else {},
        "feed_cas_market_status": getattr(ws, "cas_market_status", {}) if ws else {},
        "feed_pre_open_session_status": getattr(ws, "pre_open_session_status", {}) if ws else {},
        "feed_market_closed": ws.market_closed if ws else False,
        "feed_market_active": ws.market_active if ws else False,
        "feed_subscribed_at": ws.subscribed_at if ws else None,
        "feed_market_info_received": bool(ws and ws.last_market_info_at),
        "feed_initial_snapshot_received": bool(ws and ws.last_initial_snapshot_at),
        "feed_live_packet_count": ws.received_live_packets if ws else 0,
        "feed_live_tick_count": ws.received_live_ticks if ws else 0,
        "feed_initial_packet_count": ws.received_initial_packets if ws else 0,
        "feed_market_info_packet_count": ws.received_market_info_packets if ws else 0,
        "feed_reconnect_count": ws.reconnect_count if ws else 0,
        "feed_received_ticks": ws.received_ticks if ws else 0,
        "stale_instruments": len(stale),
        "stale_instrument_keys": stale,
        "unclassified_instruments": len(unclassified),
        "unclassified_instrument_keys": unclassified,
        "eligible_instruments": len(eligible),
        "fresh_instruments": max(0, len(eligible) - len(stale)),
        "instrument_freshness": instrument_fresh,
        "instrument_market_classified": instrument_market_classified,
        "feed_blocked_market_ticks": getattr(ws, "blocked_market_ticks", 0) if ws else 0,
        "feed_stale_event_ticks": getattr(ws, "stale_event_ticks", 0) if ws else 0,
        "feed_repairing": bool(ws and ws.repairing),
        "feed_repair_blocked_ticks": getattr(ws, "repair_blocked_ticks", 0) if ws else 0,
        "telegram_delivery_enabled": telegram_delivery_enabled,
        "telegram_configured": telegram_configured,
        "telegram_worker_running": telegram_worker_running,
        "universe_version": runtime.universe.version if runtime else None,
        "universe_instruments": len(runtime.universe.instruments) if runtime else 0,
        "signal_suite_enabled": settings.enable_signal_suite,
        "alert_only": True,
        "order_placement_enabled": False,
    }


@app.get("/ready")
def ready():
    snapshot = readiness_snapshot(engine, runtime, initializing, startup_error)
    return JSONResponse(
        status_code=200 if snapshot["ready"] else 503,
        content=snapshot,
    )


@app.get("/live")
def live():
    return {"live": True, "alert_only": True, "order_placement_enabled": False}


@app.get("/status")
async def status():
    return await health()


@app.get("/ping")
async def ping():
    # Keep external uptime-monitor responses tiny and independent of runtime/DB state.
    return Response(status_code=204, headers={"Cache-Control": "no-store"})


@app.get("/")
async def root():
    strategies = ["MOMENTUM_EXPLOSION", "HYBRID_CALL_PUT"]
    if settings.enable_signal_suite:
        strategies.extend([
            "BIG_MOMENTUM", "VOLUME_BREAKOUT", "BREAKOUT_RETEST",
            "TREND_CONTINUATION", "PULLBACK_RECOVERY", "VWAP_RECLAIM",
            "MTF_TREND_ALIGNMENT",
        ])
    return {
        "service": "NSE F&O Signal Alert Bot",
        "strategies": strategies,
        "signal_suite_enabled": settings.enable_signal_suite,
        "alert_only": True,
        "order_placement_enabled": False,
    }
