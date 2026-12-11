from dataclasses import dataclass

import pytest

from app.engines import EngineManager, MomentumExplosionEngine, HybridCallPutEngine, ReservedEngine


@dataclass
class FakeSignal:
    signal_id: str = "s1"
    module: str = "MOMENTUM_EXPLOSION"
    metadata: dict | None = None


class FakeStrategy:
    def __init__(self):
        self.calls = []
        self.persisted = []

    def evaluate(self, symbol, history, index_df=None, gap_pct=None):
        self.calls.append((symbol, history, index_df, gap_pct))
        return FakeSignal(metadata={})

    def mark_persisted(self, signal):
        self.persisted.append(signal)


class FakeHybridStrategy:
    def __init__(self):
        self.calls = []

    def evaluate(self, symbol, history, call_guarded=False):
        self.calls.append((symbol, history, call_guarded))
        return FakeSignal(module="HYBRID_CALL_PUT", metadata={})


class FakeTick:
    pass


def test_momentum_and_hybrid_are_independent_active_engines():
    manager = EngineManager([
        MomentumExplosionEngine(FakeStrategy()),
        HybridCallPutEngine(FakeHybridStrategy(), enabled=True),
    ])
    assert manager.active_engine_ids == ("MOMENTUM_EXPLOSION", "HYBRID_CALL_PUT")
    assert manager.registered_engine_ids == ("MOMENTUM_EXPLOSION", "HYBRID_CALL_PUT")


def test_manager_routes_candle_close_only_to_enabled_engine():
    strategy = FakeStrategy()
    manager = EngineManager([MomentumExplosionEngine(strategy), HybridCallPutEngine(FakeHybridStrategy(), enabled=False)])
    candle, history, index_df = object(), object(), object()

    signals = manager.on_candle_close(
        candle, history,
        {"symbol": "NIFTY", "index_df": index_df, "gap_pct": 0.2},
    )

    assert len(signals) == 1
    assert strategy.calls == [("NIFTY", history, index_df, 0.2)]


def test_manager_dispatches_tick_and_persisted_lifecycle():
    strategy = FakeStrategy()
    engine = MomentumExplosionEngine(strategy)
    manager = EngineManager([engine, ReservedEngine()])
    tick = FakeTick()
    manager.on_tick(tick, {"feed": "UPSTOX"})

    signal = FakeSignal(metadata={})
    manager.mark_persisted(signal)
    assert strategy.persisted == [signal]
    assert manager.get_active_signals() == [signal]

    manager.mark_closed(signal)
    assert manager.get_active_signals() == []


def test_option_resolution_is_routed_to_signal_owning_engine():
    strategy = FakeStrategy()
    engine = MomentumExplosionEngine(strategy)
    manager = EngineManager([engine, ReservedEngine()])
    signal = FakeSignal(metadata={})
    contract = {"status": "AVAILABLE", "strike": 25000}

    manager.on_option_resolved(signal, contract)

    assert signal.metadata["option_contract"] == contract


def test_duplicate_engine_ids_are_rejected():
    with pytest.raises(ValueError, match="already registered"):
        EngineManager([MomentumExplosionEngine(FakeStrategy()), MomentumExplosionEngine(FakeStrategy())])


def test_future_engine_can_be_registered_without_changing_momentum_adapter():
    class FutureEngine(ReservedEngine):
        engine_id = "FUTURE_STRATEGY"
        enabled = True

    manager = EngineManager([MomentumExplosionEngine(FakeStrategy()), ReservedEngine()])
    future = FutureEngine()
    manager.register(future)

    assert manager.is_enabled("MOMENTUM_EXPLOSION") is True
    assert manager.is_enabled("FUTURE_STRATEGY") is True
    assert manager.is_enabled("HYBRID_CALL_PUT") is False


def test_hybrid_engine_dispatches_independently_with_call_guard_context():
    strategy = FakeHybridStrategy()
    manager = EngineManager([
        MomentumExplosionEngine(FakeStrategy()),
        HybridCallPutEngine(strategy, enabled=True),
    ])
    history = object()
    signals = manager.on_candle_close(
        object(), history, {"symbol": "RELIANCE", "call_guarded": True}
    )
    assert len(signals) == 2
    hybrid = next(signal for signal in signals if signal.module == "HYBRID_CALL_PUT")
    assert hybrid is not None
    assert strategy.calls == [("RELIANCE", history, False)]

def test_hybrid_close_callback_anchors_cooldown_to_exit_time():
    from datetime import datetime, timedelta, timezone
    from app.strategies.hybrid_call_put import HybridCallPutStrategy, HybridConfig
    from app.signals.models import Signal

    stamp = datetime(2026, 12, 10, 5, 0, tzinfo=timezone.utc)
    closed_at = stamp + timedelta(minutes=20)
    strategy = HybridCallPutStrategy(HybridConfig(cooldown_minutes=30))
    engine = HybridCallPutEngine(strategy, enabled=True)
    manager = EngineManager([engine])
    signal = Signal.create("RELIANCE", "HYBRID_CALL_PUT", "CALL", "TIER_A", stamp, 100.0, {})

    # Simulate a process restart: the engine registry is rehydrated from DB.
    manager.restore_active(signal)
    assert manager.get_active_signals() == [signal]
    manager.mark_closed(signal.signal_id, "HYBRID_CALL_PUT", closed_at=closed_at)

    assert strategy.cooldown_active("RELIANCE", "CALL", closed_at + timedelta(minutes=29)) is True
    assert strategy.cooldown_active("RELIANCE", "CALL", closed_at + timedelta(minutes=30)) is False
    assert engine.get_active_signals() == []
