def readiness_snapshot(engine, runtime, initializing=False, startup_error=None):
    """Return dependency-aware readiness, including the alert-delivery path."""
    database = False
    try:
        with engine.connect() as connection:
            connection.exec_driver_sql("SELECT 1")
        database = True
    except Exception:
        pass

    universe_count = 0
    universe_version = None
    universe_valid = False
    universe_error = None
    if runtime is not None and getattr(runtime, "universe", None) is not None:
        universe = runtime.universe
        universe_count = len(getattr(universe, "instruments", []))
        universe_version = getattr(universe, "version", None)
        try:
            universe.validate()
            universe_valid = True
        except Exception as exc:
            universe_error = str(exc)

    ws = getattr(runtime, "ws", None) if runtime is not None else None
    feed_connected = bool(ws is not None and ws.connected)
    feed_fresh = bool(feed_connected and ws.feed_fresh())
    tick_age = ws.tick_age_seconds() if ws is not None else None
    signal_stale_seconds = getattr(ws, "signal_stale_seconds", None) if ws is not None else None
    signal_tick_fresh = (
        None if ws is None or getattr(ws, "market_closed", False) else bool(
            tick_age is not None and signal_stale_seconds is not None
            and tick_age <= signal_stale_seconds
        )
    )
    stale_instruments = ws.stale_keys() if ws is not None and hasattr(ws, "stale_keys") else None
    subscribed_instruments = len(getattr(ws, "keys", [])) if ws is not None else 0
    eligible_keys = ws.eligible_keys() if ws is not None and hasattr(ws, "eligible_keys") else None
    eligible_instruments = len(eligible_keys) if eligible_keys is not None else None
    unclassified_instruments = ws.unclassified_keys() if ws is not None and hasattr(ws, "unclassified_keys") else []
    fresh_instruments = (
        max(0, eligible_instruments - len(stale_instruments))
        if stale_instruments is not None and eligible_instruments is not None else None
    )
    instrument_freshness = None
    instrument_market_classified = None
    if stale_instruments is not None and eligible_instruments is not None:
        market_closed = bool(getattr(ws, "market_closed", False))
        instrument_freshness = (
            bool(not unclassified_instruments) and (
                market_closed
                or bool(eligible_instruments > 0 and not stale_instruments)
            )
        )
        # A quiet instrument is not evidence of a broken feed. Live tick
        # freshness is checked globally above; per-symbol staleness remains
        # visible and that symbol cannot generate a signal until it ticks.
        instrument_market_classified = (
            bool(not unclassified_instruments)
            and (market_closed or eligible_instruments > 0)
        )
    runtime_running = bool(runtime is not None and runtime.running)

    settings = getattr(runtime, "settings", None) if runtime is not None else None
    telegram_delivery_enabled = bool(
        settings is not None and getattr(settings, "enable_telegram_delivery", False)
    )
    telegram_configured = bool(
        settings is not None
        and settings.telegram_bot_token
        and settings.telegram_chat_id
    )
    tasks = getattr(runtime, "tasks", []) if runtime is not None else []
    delivery_task = next(
        (task for task in tasks if task.get_name() == "telegram-outbox"),
        None,
    )
    telegram_worker_running = bool(
        delivery_task is not None and not delivery_task.done()
    )

    checks = {
        "database": database,
        "runtime": runtime_running,
        "initialization_complete": not initializing and startup_error is None,
        "universe_valid": universe_valid,
        "feed_connected": feed_connected,
        "feed_fresh": feed_fresh,
        # Telegram is an optional, fail-closed delivery channel. In signal-only
        # safe mode, its absent credentials and stopped worker are intentional.
        "telegram_configured": (not telegram_delivery_enabled or telegram_configured),
        "telegram_worker_running": (not telegram_delivery_enabled or telegram_worker_running),
    }
    if instrument_market_classified is not None:
        checks["instrument_market_classified"] = instrument_market_classified
    reasons = [name for name, passed in checks.items() if not passed]

    return {
        "ready": not reasons,
        "checks": checks,
        "not_ready_reasons": reasons,
        "initializing": bool(initializing),
        "startup_error": startup_error,
        "universe_error": universe_error,
        "universe_version": universe_version,
        "universe_instruments": universe_count,
        "feed_tick_age_seconds": tick_age,
        "feed_signal_stale_seconds": signal_stale_seconds,
        "feed_signal_tick_fresh": signal_tick_fresh,
        "feed_stale_signal_ticks": getattr(ws, "stale_signal_ticks", 0) if ws is not None else 0,
        "instrument_freshness": instrument_freshness,
        "instrument_market_classified": instrument_market_classified,
        "feed_packet_age_seconds": ws.packet_age_seconds() if ws is not None and hasattr(ws, "packet_age_seconds") else None,
        "feed_valid_packet_age_seconds": (
            None if ws is None or getattr(ws, "last_valid_packet_at", None) is None
            else max(0.0, ws._clock() - ws.last_valid_packet_at)
        ),
        "feed_last_error_stage": getattr(ws, "last_error_stage", None) if ws is not None else None,
        "feed_last_handshake_status": getattr(ws, "last_handshake_status", None) if ws is not None else None,
        "feed_last_error_type": getattr(ws, "last_error", None) if ws is not None else None,
        "feed_heartbeat_failures": getattr(ws, "heartbeat_failures", 0) if ws is not None else 0,
        "feed_market_status": getattr(ws, "market_status", {}) if ws is not None else {},
        "feed_cas_market_status": getattr(ws, "cas_market_status", {}) if ws is not None else {},
        "feed_pre_open_session_status": getattr(ws, "pre_open_session_status", {}) if ws is not None else {},
        "feed_market_closed": getattr(ws, "market_closed", False) if ws is not None else False,
        "feed_market_active": getattr(ws, "market_active", False) if ws is not None else False,
        "feed_market_info_received": bool(ws is not None and getattr(ws, "last_market_info_at", None)),
        "feed_initial_snapshot_received": bool(ws is not None and getattr(ws, "last_initial_snapshot_at", None)),
        "feed_live_packet_count": getattr(ws, "received_live_packets", 0) if ws is not None else 0,
        "feed_live_tick_count": getattr(ws, "received_live_ticks", 0) if ws is not None else 0,
        "feed_initial_packet_count": getattr(ws, "received_initial_packets", 0) if ws is not None else 0,
        "feed_market_info_packet_count": getattr(ws, "received_market_info_packets", 0) if ws is not None else 0,
        "feed_reconnect_count": getattr(ws, "reconnect_count", 0) if ws is not None else 0,
        "feed_stale_seconds": ws.stale_seconds if ws is not None else None,
        "feed_received_ticks": getattr(ws, "received_ticks", 0) if ws is not None else 0,
        "feed_blocked_market_ticks": getattr(ws, "blocked_market_ticks", 0) if ws is not None else 0,
        "feed_stale_event_ticks": getattr(ws, "stale_event_ticks", 0) if ws is not None else 0,
        "feed_repairing": bool(ws is not None and getattr(ws, "repairing", False)),
        "feed_repair_blocked_ticks": getattr(ws, "repair_blocked_ticks", 0) if ws is not None else 0,
        "feed_subscribed_instruments": subscribed_instruments,
        "feed_eligible_instruments": eligible_instruments,
        "feed_fresh_instruments": fresh_instruments,
        "feed_stale_instruments": len(stale_instruments) if stale_instruments is not None else None,
        "feed_stale_instrument_keys": stale_instruments,
        "feed_unclassified_instruments": len(unclassified_instruments),
        "feed_unclassified_instrument_keys": unclassified_instruments,
        "signal_suite_enabled": getattr(settings, "enable_signal_suite", False),
        "telegram_delivery_enabled": telegram_delivery_enabled,
        "telegram_configured": telegram_configured,
        "telegram_worker_running": telegram_worker_running,
        "alert_only": True,
        "order_placement_enabled": False,
    }
