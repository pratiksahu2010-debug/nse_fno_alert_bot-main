import asyncio
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import Session, sessionmaker

from app.database.connection import Base
from app.database.models import OutboxRow, SignalRow, SignalEventRow, TradeRow, RiskLevelRow
from app.runtime import LiveRuntime
from app.signals.coordinator import SignalCoordinator
from app.signals.models import Signal


def _signal(stamp=None):
    stamp = stamp or datetime.now(timezone.utc)
    return Signal.create(
        "NSE:TEST", "MOMENTUM_EXPLOSION", "CALL", "MOMENTUM_EXPANSION",
        stamp, 100.0, {
            "atr": 1.0, "structure_low": 95.0, "stop_loss": 99.0,
            "target_1_r": 1.5, "target_2_r": 2.5,
            "box_high": 100.0, "box_low": 98.0,
        },
    )


def _runtime(engine):
    runtime = object.__new__(LiveRuntime)
    runtime.Session = sessionmaker(bind=engine, expire_on_commit=False)
    runtime.settings = SimpleNamespace(
        sl_atr_buffer=0.2, target_1_r=1.0, target_2_r=2.0, timezone="Asia/Kolkata"
    )
    runtime.coordinator = SignalCoordinator()
    runtime.momentum = SimpleNamespace(last_signal={})
    runtime.hybrid = SimpleNamespace(last_signal={})
    runtime.universe = SimpleNamespace(instruments=[{"symbol": "NSE:TEST", "instrument_key": "NSE_FO|TEST"}])
    runtime.orb_done = set()
    runtime.option_enrichment_semaphore = asyncio.Semaphore(1)
    runtime._has_open_trade = lambda _symbol: False
    runtime._resolve_option_context = AsyncMock(return_value={
        "status":"AVAILABLE","instrument_key":"NSE_FO|OPT","strike":100,
        "expiry":"2026-12-31","ltp":10.0,"spread_pct":0.5,
    })
    return runtime


def test_signal_and_alert_outbox_commit_before_memory_deduplication():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    runtime = _runtime(engine)
    candle = SimpleNamespace(high=101.0, low=99.0)

    signal = _signal(datetime.now(timezone.utc))
    assert asyncio.run(LiveRuntime._persist_signal(runtime, signal, candle)) is True
    assert len(runtime.coordinator.ids) == 1
    assert "NSE:TEST" in runtime.momentum.last_signal

    # Repeated delivery of the same completed-candle signal is suppressed.
    assert asyncio.run(LiveRuntime._persist_signal(runtime, signal, candle)) is False
    with Session(engine) as session:
        assert session.scalar(select(func.count()).select_from(SignalRow)) == 1
        assert session.scalar(select(func.count()).select_from(OutboxRow)) == 1
        assert session.scalar(select(func.count()).select_from(TradeRow)) == 1
        assert session.scalar(select(func.count()).select_from(RiskLevelRow)) == 1
    engine.dispose()


def test_failed_persistence_does_not_advance_memory_cooldown_or_dedupe(monkeypatch):
    import app.runtime as runtime_module

    class FailedRepository:
        def __init__(self, session):
            pass

        def save_with_alert(self, *args, **kwargs):
            return False

    monkeypatch.setattr(runtime_module, "SignalRepository", FailedRepository)
    runtime = _runtime(None)
    runtime.Session = lambda: _NullSession()
    signal = _signal()

    assert asyncio.run(LiveRuntime._persist_signal(runtime, signal, SimpleNamespace(high=101.0, low=99.0))) is False
    assert runtime.coordinator.ids == set()
    assert runtime.coordinator.by_symbol_day == {}
    assert runtime.momentum.last_signal == {}


class _NullSession:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def test_restart_restores_latest_momentum_timestamp_and_signal_ids():
    from zoneinfo import ZoneInfo
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    now = datetime.now(ZoneInfo("Asia/Kolkata"))
    today = now.date()
    first = datetime.combine(today, datetime.min.time(), tzinfo=ZoneInfo("Asia/Kolkata")).replace(hour=10).astimezone(timezone.utc)
    latest = first.replace(minute=35)
    with Session(engine) as session:
        for sid, stamp in (("older", first), ("newer", latest)):
            session.add(SignalRow(
                signal_id=sid, symbol="NSE:TEST", module="MOMENTUM_EXPLOSION",
                direction="CALL", setup="MOMENTUM_EXPANSION", timestamp=stamp,
                entry=100.0, metadata_json="{}", relation="INDEPENDENT",
            ))
        session.commit()

    runtime = _runtime(engine)
    LiveRuntime._restore_module_state(runtime)
    restored = runtime.momentum.last_signal["NSE:TEST"]
    if restored.tzinfo is None:
        restored = restored.replace(tzinfo=timezone.utc)
    assert restored == latest.astimezone(timezone.utc)
    assert runtime.coordinator.ids == {"older", "newer"}
    engine.dispose()


def test_restart_recovers_cooldown_even_when_optional_signal_metadata_is_corrupt():
    from zoneinfo import ZoneInfo

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    now = datetime.now(ZoneInfo("Asia/Kolkata"))
    stamp = datetime.combine(now.date(), datetime.min.time(), tzinfo=ZoneInfo("Asia/Kolkata")).replace(
        hour=11, minute=25
    ).astimezone(timezone.utc)
    with Session(engine) as session:
        session.add(SignalRow(
            signal_id="legacy-corrupt-meta", symbol="NSE:TEST",
            module="MOMENTUM_EXPLOSION", direction="CALL",
            setup="SQUEEZE_DONCHIAN_BREAKOUT", timestamp=stamp,
            entry=100.0, metadata_json="{not-json", relation="INDEPENDENT",
        ))
        session.commit()

    runtime = _runtime(engine)
    runtime.momentum.daily_counts = {}
    runtime.momentum.pending_breakouts = {}
    LiveRuntime._restore_module_state(runtime)

    assert runtime.momentum.last_signal["NSE:TEST"] == stamp
    assert runtime.momentum.daily_counts[("NSE:TEST", now.date().isoformat())] == 1
    assert runtime.coordinator.ids == {"legacy-corrupt-meta"}
    assert runtime.momentum.pending_breakouts == {}
    engine.dispose()


def test_restart_restores_pending_breakout_from_valid_signal_metadata():
    from zoneinfo import ZoneInfo

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    now = datetime.now(ZoneInfo("Asia/Kolkata"))
    stamp = datetime.combine(now.date(), datetime.min.time(), tzinfo=ZoneInfo("Asia/Kolkata")).replace(
        hour=10, minute=5
    ).astimezone(timezone.utc)
    with Session(engine) as session:
        session.add(SignalRow(
            signal_id="breakout-restored", symbol="NSE:TEST",
            module="MOMENTUM_EXPLOSION", direction="CALL",
            setup="SQUEEZE_DONCHIAN_BREAKOUT", timestamp=stamp,
            entry=101.0,
            metadata_json='{"breakout_level": 100.5, "entry_type": "TRIGGER_CLOSE"}',
            relation="INDEPENDENT",
        ))
        session.commit()

    runtime = _runtime(engine)
    runtime.momentum.daily_counts = {}
    runtime.momentum.pending_breakouts = {}
    LiveRuntime._restore_module_state(runtime)

    restored = runtime.momentum.pending_breakouts["NSE:TEST"]
    assert restored["direction"] == "CALL"
    assert restored["level"] == 100.5
    assert restored["timestamp"] == stamp
    engine.dispose()


def test_persisted_trade_state_continues_after_runtime_restart():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    stamp = datetime(2026, 12, 7, 4, 0, tzinfo=timezone.utc)
    with Session(engine) as session:
        session.add(SignalRow(
            signal_id="trade-recovery", symbol="NSE:TEST", module="ORB_GAP",
            direction="CALL", setup="ORB", timestamp=stamp, entry=100.0,
            metadata_json="{}", relation="INDEPENDENT",
        ))
        session.add(TradeRow(
            signal_id="trade-recovery",
            state_json='{"state":"ENTRY_ACTIVE","entry":100.0,"sl":95.0,"original_sl":95.0,"tp1":105.0,"tp2":110.0,"tp1_hit":false,"trail_sl":95.0}',
        ))
        session.commit()

    runtime = object.__new__(LiveRuntime)
    runtime.Session = sessionmaker(bind=engine, expire_on_commit=False)
    runtime.settings = SimpleNamespace(timezone="Asia/Kolkata")
    runtime.universe = SimpleNamespace(instruments=[{
        "symbol": "NSE:TEST", "instrument_key": "NSE_FO|TEST",
    }])
    candle = SimpleNamespace(
        instrument_key="NSE_FO|TEST", high=106.0, low=101.0,
        close=104.0, end=stamp + timedelta(minutes=5),
    )
    asyncio.run(LiveRuntime._manage_trades(runtime, candle, [candle]))

    with Session(engine) as session:
        trade = session.get(TradeRow, "trade-recovery")
        state = __import__("json").loads(trade.state_json)
        assert state["state"] == "BREAKEVEN_ACTIVE"
        assert state["tp1_hit"] is True
        assert state["trail_sl"] == 100.0
        events = session.query(SignalEventRow).filter_by(signal_id="trade-recovery").all()
        assert [event.event for event in events] == ["TP1_HIT"]
    engine.dispose()


def test_corrupt_trade_state_does_not_block_other_persisted_trades():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    stamp = datetime(2026, 12, 7, 4, 0, tzinfo=timezone.utc)
    with Session(engine) as session:
        for signal_id in ("broken-trade", "healthy-trade"):
            session.add(SignalRow(
                signal_id=signal_id, symbol="NSE:TEST", module="ORB_GAP",
                direction="CALL", setup="ORB", timestamp=stamp, entry=100.0,
                metadata_json="{}", relation="INDEPENDENT",
            ))
        session.add(TradeRow(signal_id="broken-trade", state_json="{bad-json"))
        session.add(TradeRow(
            signal_id="healthy-trade",
            state_json='{"state":"ENTRY_ACTIVE","entry":100.0,"sl":95.0,"original_sl":95.0,"tp1":105.0,"tp2":110.0,"tp1_hit":false,"trail_sl":95.0}',
        ))
        session.commit()

    runtime = object.__new__(LiveRuntime)
    runtime.Session = sessionmaker(bind=engine, expire_on_commit=False)
    runtime.settings = SimpleNamespace(timezone="Asia/Kolkata")
    runtime.universe = SimpleNamespace(instruments=[{
        "symbol": "NSE:TEST", "instrument_key": "NSE_FO|TEST",
    }])
    candle = SimpleNamespace(
        instrument_key="NSE_FO|TEST", high=106.0, low=101.0,
        close=104.0, end=stamp + timedelta(minutes=5),
    )
    asyncio.run(LiveRuntime._manage_trades(runtime, candle, [candle]))

    with Session(engine) as session:
        broken = session.get(TradeRow, "broken-trade")
        healthy = session.get(TradeRow, "healthy-trade")
        assert broken.state_json == "{bad-json"
        healthy_state = __import__("json").loads(healthy.state_json)
        assert healthy_state["state"] == "BREAKEVEN_ACTIVE"
        assert healthy_state["trail_sl"] == 100.0
    engine.dispose()


def _hybrid_signal(symbol, signal_id_time):
    return Signal.create(
        symbol, "HYBRID_CALL_PUT", "CALL", "TIER_A",
        signal_id_time, 100.0,
        {"tier": "A", "sl": 98.5, "target": 103.0, "rr": 2.0},
    )


def _save_hybrid(session, signal, **kwargs):
    from app.database.repositories import SignalRepository
    levels = {"entry": 100.0, "sl": 98.5, "tp1": 103.0, "tp2": 103.0}
    state = {"state": "ENTRY_ACTIVE", "entry": 100.0, "original_sl": 98.5}
    return SignalRepository(session).save_with_alert(
        signal, "paper signal", levels, state, **kwargs
    )


def test_repository_atomically_blocks_second_active_trade_for_same_symbol():
    import json
    from app.database.repositories import SignalRepository

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    stamp = datetime(2026, 12, 10, 5, 0, tzinfo=timezone.utc)
    with Session(engine) as session:
        first = _hybrid_signal("RELIANCE", stamp)
        second = _hybrid_signal("RELIANCE", stamp + timedelta(minutes=5))
        assert _save_hybrid(session, first) is True
        assert _save_hybrid(session, second) is False
        trade = session.get(TradeRow, first.signal_id)
        state = json.loads(trade.state_json)
        state["state"] = "CLOSED"
        trade.state_json = json.dumps(state)
        session.commit()
        assert _save_hybrid(session, second) is True
    engine.dispose()


def test_repository_daily_cap_is_per_symbol_and_enforced_inside_entry_transaction():
    import json
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    stamp = datetime(2026, 12, 10, 5, 0, tzinfo=timezone.utc)
    day_start = datetime(2026, 12, 10, 0, 0, tzinfo=timezone.utc)
    with Session(engine) as session:
        first = _hybrid_signal("RELIANCE", stamp)
        assert _save_hybrid(
            session, first, daily_signal_cap=1, daily_signal_start=day_start,
            daily_signal_module="HYBRID_CALL_PUT",
        ) is True
        trade = session.get(TradeRow, first.signal_id)
        state = json.loads(trade.state_json)
        state["state"] = "CLOSED"
        trade.state_json = json.dumps(state)
        session.commit()
        repeated = _hybrid_signal("RELIANCE", stamp + timedelta(minutes=5))
        other_symbol = _hybrid_signal("TCS", stamp + timedelta(minutes=5))
        assert _save_hybrid(
            session, repeated, daily_signal_cap=1, daily_signal_start=day_start,
            daily_signal_module="HYBRID_CALL_PUT",
        ) is False
        assert _save_hybrid(
            session, other_symbol, daily_signal_cap=1, daily_signal_start=day_start,
            daily_signal_module="HYBRID_CALL_PUT",
        ) is True
    engine.dispose()


def test_restart_restores_hybrid_cooldown_from_persisted_exit_timestamp():
    import json
    from zoneinfo import ZoneInfo

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    now = datetime.now(ZoneInfo("Asia/Kolkata"))
    stamp = datetime.combine(now.date(), datetime.min.time(), tzinfo=ZoneInfo("Asia/Kolkata")).replace(
        hour=11, minute=10
    ).astimezone(timezone.utc)
    exit_at = stamp + timedelta(minutes=24)
    with Session(engine) as session:
        session.add(SignalRow(
            signal_id="hybrid-closed-cooldown", symbol="RELIANCE",
            module="HYBRID_CALL_PUT", direction="PUT", setup="TIER_A",
            timestamp=stamp, entry=100.0, metadata_json="{}",
            relation="INDEPENDENT",
        ))
        session.add(TradeRow(
            signal_id="hybrid-closed-cooldown",
            state_json=json.dumps({"state": "CLOSED", "exit_timestamp": exit_at.isoformat()}),
        ))
        session.commit()

    runtime = _runtime(engine)
    LiveRuntime._restore_module_state(runtime)
    assert runtime.hybrid.last_signal[("RELIANCE", "PUT")] == exit_at
    engine.dispose()


def test_restart_rehydrates_active_hybrid_engine_signal_for_exit_callback():
    from zoneinfo import ZoneInfo
    from app.engines import EngineManager, HybridCallPutEngine
    from app.strategies.hybrid_call_put import HybridCallPutStrategy, HybridConfig

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    now = datetime.now(ZoneInfo("Asia/Kolkata"))
    stamp = datetime.combine(now.date(), datetime.min.time(), tzinfo=ZoneInfo("Asia/Kolkata")).replace(
        hour=11, minute=10
    ).astimezone(timezone.utc)
    signal = _hybrid_signal("RELIANCE", stamp)
    with Session(engine) as session:
        session.add(SignalRow(
            signal_id=signal.signal_id, symbol=signal.symbol, module=signal.module,
            direction=signal.direction, setup=signal.setup, timestamp=signal.timestamp,
            entry=signal.entry, metadata_json="{}", relation="INDEPENDENT",
        ))
        session.add(TradeRow(
            signal_id=signal.signal_id,
            state_json='{"state":"ENTRY_ACTIVE","entry":100.0,"original_sl":98.5,"target":103.0}',
        ))
        session.commit()

    runtime = _runtime(engine)
    strategy = HybridCallPutStrategy(HybridConfig(cooldown_minutes=30))
    runtime.hybrid = strategy
    runtime.engine_manager = EngineManager([HybridCallPutEngine(strategy)])
    LiveRuntime._restore_module_state(runtime)

    restored = runtime.engine_manager.get_active_signals()
    assert len(restored) == 1
    assert restored[0].signal_id == signal.signal_id
    closed_at = stamp + timedelta(minutes=20)
    runtime.engine_manager.mark_closed(
        signal.signal_id, "HYBRID_CALL_PUT", closed_at=closed_at
    )
    assert strategy.cooldown_active("RELIANCE", "CALL", closed_at + timedelta(minutes=29)) is True
    assert strategy.cooldown_active("RELIANCE", "CALL", closed_at + timedelta(minutes=30)) is False
    engine.dispose()


def test_restart_restores_hybrid_cooldown_from_session_expiry_timestamp():
    import json
    from zoneinfo import ZoneInfo

    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    now = datetime.now(ZoneInfo("Asia/Kolkata"))
    stamp = datetime.combine(now.date(), datetime.min.time(), tzinfo=ZoneInfo("Asia/Kolkata")).replace(
        hour=11, minute=10
    ).astimezone(timezone.utc)
    expired_at = stamp + timedelta(hours=4)
    with Session(engine) as session:
        session.add(SignalRow(
            signal_id="hybrid-expired-cooldown", symbol="RELIANCE",
            module="HYBRID_CALL_PUT", direction="CALL", setup="TIER_A",
            timestamp=stamp, entry=100.0, metadata_json="{}",
            relation="INDEPENDENT",
        ))
        session.add(TradeRow(
            signal_id="hybrid-expired-cooldown",
            state_json=json.dumps({"state": "EXPIRED", "expired_at": expired_at.isoformat()}),
        ))
        session.commit()

    runtime = _runtime(engine)
    LiveRuntime._restore_module_state(runtime)
    assert runtime.hybrid.last_signal[("RELIANCE", "CALL")] == expired_at
    engine.dispose()


def test_restart_restores_hybrid_same_direction_cooldown_from_persisted_signal():
    from zoneinfo import ZoneInfo
    engine = create_engine("sqlite+pysqlite:///:memory:")
    Base.metadata.create_all(engine)
    now = datetime.now(ZoneInfo("Asia/Kolkata"))
    stamp = datetime.combine(now.date(), datetime.min.time(), tzinfo=ZoneInfo("Asia/Kolkata")).replace(
        hour=11, minute=10
    ).astimezone(timezone.utc)
    with Session(engine) as session:
        session.add(SignalRow(
            signal_id="hybrid-cooldown", symbol="RELIANCE",
            module="HYBRID_CALL_PUT", direction="PUT", setup="TIER_A",
            timestamp=stamp, entry=100.0, metadata_json="{}",
            relation="INDEPENDENT",
        ))
        session.commit()
    runtime = _runtime(engine)
    LiveRuntime._restore_module_state(runtime)
    assert runtime.hybrid.last_signal[("RELIANCE", "PUT")] == stamp
    engine.dispose()
