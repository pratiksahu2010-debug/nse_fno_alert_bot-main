import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace, MethodType

from app.runtime import LiveRuntime
from app.signals.models import Signal


class FakeCoordinator:
    def __init__(self):
        self.ids = set()

    def classify(self, signal):
        return None

    def accept(self, signal):
        self.ids.add(signal.signal_id)


class FakeSession:
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class FakeRepository:
    last_kwargs = None

    def __init__(self, session):
        pass

    def save_with_alert(self, *args, **kwargs):
        FakeRepository.last_kwargs = kwargs
        return True


def test_persist_signal_does_not_wait_for_option_chain(monkeypatch):
    import app.runtime as runtime_module

    monkeypatch.setattr(runtime_module, "SignalRepository", FakeRepository)
    monkeypatch.setattr(runtime_module, "structural_stop", lambda *args: 95.0)
    monkeypatch.setattr(runtime_module, "calculate_levels", lambda *args: {
        "entry": 100.0, "sl": 95.0, "tp1": 105.0, "tp2": 110.0, "rr": 2.0,
    })
    monkeypatch.setattr(runtime_module, "format_signal", lambda *args, **kwargs: "underlying alert")

    runtime = object.__new__(LiveRuntime)
    runtime.settings = SimpleNamespace(
        sl_atr_buffer=0.2, target_1_r=1.0, target_2_r=2.0,
        enable_option_context=True, timezone="Asia/Kolkata",
        option_context_timeout_seconds=30,  # misconfigured env must not release before Upstox enrichment completes
    )
    runtime.coordinator = FakeCoordinator()
    runtime.Session = FakeSession
    runtime.option_tasks = set()
    runtime.momentum = SimpleNamespace(last_signal={})
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow_enrichment(self, signal, levels):
        started.set()
        await release.wait()

    runtime._enrich_pending_option_context = MethodType(slow_enrichment, runtime)
    signal = Signal.create(
        "ABC", "BIG_MOMENTUM", "CALL", "BULLISH", datetime.now(timezone.utc),
        100.0, {"atr": 1.0},
    )
    candle = SimpleNamespace(high=101.0, low=99.0)

    async def run():
        saved = await runtime._persist_signal(signal, candle)
        assert saved is True
        assert FakeRepository.last_kwargs["option_context_pending"] is True
        assert FakeRepository.last_kwargs["option_context_timeout_seconds"] == 180  # enforce the safe minimum
        await asyncio.sleep(0)
        assert started.is_set()
        assert len(runtime.option_tasks) == 1
        for task in list(runtime.option_tasks):
            task.cancel()
        await asyncio.gather(*list(runtime.option_tasks), return_exceptions=True)

    asyncio.run(run())


def test_option_enrichment_releases_waiting_alert_with_resolved_context(monkeypatch):
    from datetime import timedelta
    from sqlalchemy import create_engine, select
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool
    from app.database.connection import Base
    from app.database.models import OutboxRow, SignalRow

    import app.runtime as runtime_module

    # The enrichment update runs in asyncio.to_thread, so share the same
    # in-memory SQLite connection across the test thread and worker thread.
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)
    signal = Signal.create(
        "ABC", "BIG_MOMENTUM", "CALL", "BULLISH",
        datetime.now(timezone.utc), 100.0, {"atr": 1.0},
    )
    with SessionLocal() as session:
        session.add(SignalRow(
            signal_id=signal.signal_id, symbol=signal.symbol,
            module=signal.module, direction=signal.direction,
            setup=signal.setup, timestamp=signal.timestamp,
            entry=signal.entry, metadata_json="{}", relation="INDEPENDENT",
        ))
        session.add(OutboxRow(
            alert_id=signal.signal_id, body="pending option context",
            status="WAITING_CONTEXT",
            lease_until=datetime.now(timezone.utc) + timedelta(seconds=30),
        ))
        session.commit()

    runtime = object.__new__(LiveRuntime)
    runtime.Session = SessionLocal
    runtime.option_enrichment_semaphore = asyncio.Semaphore(1)

    async def resolved(self, sig):
        return {"status": "AVAILABLE", "instrument_key": "NSE_FO|TEST"}

    runtime._resolve_option_context = MethodType(resolved, runtime)
    monkeypatch.setattr(
        runtime_module, "format_signal",
        lambda *args, **kwargs: "alert with resolved option contract",
    )

    asyncio.run(runtime._enrich_pending_option_context(
        signal, {"entry": 100.0, "sl": 95.0, "tp1": 105.0, "tp2": 110.0, "rr": 2.0}
    ))

    with SessionLocal() as session:
        row = session.scalar(select(OutboxRow).where(
            OutboxRow.alert_id == signal.signal_id
        ))
        assert row.status == "PENDING"
        assert row.lease_until is None
        assert row.body == "alert with resolved option contract"
    engine.dispose()



def test_option_enrichment_timeouts_are_long_enough_for_rate_limited_upstox_queue():
    from app.config import Settings

    settings = Settings()
    assert settings.option_request_timeout_seconds == 15
    assert settings.option_context_timeout_seconds == 180



def test_runtime_restart_recovers_only_expired_option_context_alerts():
    from datetime import timedelta
    from sqlalchemy import create_engine, select
    from sqlalchemy.orm import sessionmaker
    from sqlalchemy.pool import StaticPool
    from app.database.connection import Base
    from app.database.models import OutboxRow

    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)
    with SessionLocal() as session:
        session.add(OutboxRow(
            alert_id="interrupted-option-alert",
            body="Options context: UNAVAILABLE (asynchronous_lookup_pending)",
            status="WAITING_CONTEXT",
            lease_until=datetime.now(timezone.utc) - timedelta(seconds=1),
        ))
        session.add(OutboxRow(
            alert_id="still-enriching-alert",
            body="Options context: UNAVAILABLE (asynchronous_lookup_pending)",
            status="WAITING_CONTEXT",
            lease_until=datetime.now(timezone.utc) + timedelta(seconds=30),
        ))
        session.commit()

    runtime = object.__new__(LiveRuntime)
    runtime.Session = SessionLocal
    assert runtime._recover_interrupted_option_context() == 1
    with SessionLocal() as session:
        expired = session.scalar(select(OutboxRow).where(
            OutboxRow.alert_id == "interrupted-option-alert"
        ))
        active = session.scalar(select(OutboxRow).where(
            OutboxRow.alert_id == "still-enriching-alert"
        ))
        assert expired.status == "PENDING"
        assert expired.lease_until is None
        assert expired.lease_owner is None
        assert "option_context_unavailable_runtime_restart" in expired.body
        assert "asynchronous_lookup_pending" not in expired.body
        assert active.status == "WAITING_CONTEXT"
        assert active.lease_until is not None
        assert "asynchronous_lookup_pending" in active.body
    engine.dispose()


def test_option_contract_lookup_timeout_returns_explicit_unavailable_context():
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from app.signals.models import Signal

    runtime = object.__new__(LiveRuntime)
    runtime.settings = SimpleNamespace(
        enable_option_context=True,
        timezone="Asia/Kolkata",
        option_request_timeout_seconds=0.001,
    )
    runtime.universe = SimpleNamespace(instruments=[{
        "symbol": "ABC",
        "instrument_key": "NSE_EQ|ABC",
        "segment": "NSE_EQ",
    }])
    runtime.option_expiry_cache = {}
    runtime.option_contract_cache = {}

    class SlowClient:
        async def option_contracts(self, _instrument_key):
            await asyncio.sleep(1)

    runtime.client = SlowClient()
    signal = Signal.create(
        "ABC", "HYBRID_CALL_PUT", "CALL", "TIMEOUT_TEST",
        datetime.now(timezone.utc), 100.0, {},
    )

    result = asyncio.run(runtime._resolve_option_context(signal))

    assert result == {
        "status": "UNAVAILABLE",
        "reason": "upstox_option_lookup_failed",
    }
    assert runtime.option_expiry_cache == {}
    assert runtime.option_contract_cache == {}
