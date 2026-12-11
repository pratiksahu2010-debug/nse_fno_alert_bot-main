"""Real PostgreSQL migration and concurrency tests for CI."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from os import getenv
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, delete, text
from sqlalchemy.orm import Session

from app.database.domain_outbox import enqueue_domain_event
from app.database.event_store import AggregateVersionConflict, append_event
from app.database.migrator import (
    apply_migrations,
    discover_migrations,
    split_sql_statements,
    verify_migrations,
)
from app.database.outbox_worker import claim_domain_outbox
from app.database.models import OutboxRow, SignalEventRow, SignalRow, TradeRow
from app.database.repositories import SignalRepository
from app.signals.models import Signal
from app.database.snapshots import save_snapshot, verify_snapshot_checksum


DATABASE_URL = getenv("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="TEST_DATABASE_URL is not configured")


@pytest.fixture(scope="session")
def postgres_engine():
    engine = create_engine(DATABASE_URL, pool_size=10, max_overflow=5, pool_pre_ping=True)
    apply_migrations(engine)
    yield engine
    engine.dispose()


def test_postgres_migrations_apply_and_verify(postgres_engine):
    result = verify_migrations(postgres_engine)
    assert result == {"ok": True, "current_version": 7}


def test_postgres_migrations_adopt_existing_legacy_schema_without_losing_rows(postgres_engine):
    """Adopt a pre-ledger schema created from the original baseline DDL."""
    schema = f"legacy_adoption_{uuid4().hex}"
    with postgres_engine.begin() as connection:
        connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')

    legacy_engine = create_engine(
        DATABASE_URL,
        connect_args={"options": f"-csearch_path={schema}"},
        pool_pre_ping=True,
    )
    try:
        baseline = discover_migrations()[0]
        with legacy_engine.begin() as connection:
            for statement in split_sql_statements(baseline.sql):
                connection.exec_driver_sql(statement)
            connection.execute(
                text(
                    """
                    INSERT INTO signals
                        (signal_id, symbol, module, direction, setup, timestamp,
                         entry, metadata_json, relation)
                    VALUES
                        (:signal_id, 'RELIANCE', 'MOMENTUM_EXPLOSION', 'CALL',
                         'LEGACY_TEST', now(), 1234.5, '{}', 'INDEPENDENT')
                    """
                ),
                {"signal_id": f"legacy-{uuid4().hex[:24]}"},
            )

        result = apply_migrations(legacy_engine)
        assert result == {
            "ok": True,
            "newly_applied": [1, 2, 3, 4, 5, 6, 7],
            "current_version": 7,
        }
        assert verify_migrations(legacy_engine) == {"ok": True, "current_version": 7}

        with legacy_engine.connect() as connection:
            row = connection.execute(
                text("SELECT symbol, entry FROM signals WHERE setup = 'LEGACY_TEST'")
            ).one()
            assert row.symbol == "RELIANCE"
            assert row.entry == 1234.5
    finally:
        legacy_engine.dispose()
        with postgres_engine.begin() as connection:
            connection.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')


def test_postgres_snapshot_checksum_round_trip(postgres_engine):
    aggregate_id = str(uuid4())
    with Session(postgres_engine) as session:
        event = append_event(
            session,
            aggregate_type="snapshot-test",
            aggregate_id=aggregate_id,
            aggregate_version=1,
            event_type="Created",
            payload={"state": "ready"},
            idempotency_key=f"snapshot-{aggregate_id}",
        )
        snapshot = save_snapshot(
            session,
            aggregate_type="snapshot-test",
            aggregate_id=aggregate_id,
            aggregate_version=1,
            state={"state": "ready"},
            last_event_id=event.event_id,
        )
        session.commit()
        assert len(verify_snapshot_checksum(session, snapshot)) == 64


def test_postgres_aggregate_version_unique_constraint_serializes_writers(postgres_engine):
    aggregate_id = str(uuid4())
    barrier = Barrier(2)

    def append_with_key(key):
        with Session(postgres_engine) as session:
            barrier.wait(timeout=10)
            try:
                event = append_event(
                    session,
                    aggregate_type="concurrency-test",
                    aggregate_id=aggregate_id,
                    aggregate_version=1,
                    event_type="Created",
                    payload={"value": 1},
                    idempotency_key=key,
                )
                session.commit()
                return ("created", event.event_id)
            except AggregateVersionConflict:
                session.rollback()
                return ("conflict", None)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(append_with_key, ("writer-a", "writer-b")))

    assert sorted(result[0] for result in results) == ["conflict", "created"]


def test_postgres_same_idempotency_key_is_safe_under_concurrent_retry(postgres_engine):
    aggregate_id = str(uuid4())
    barrier = Barrier(2)

    def append_retry():
        with Session(postgres_engine) as session:
            barrier.wait(timeout=10)
            event = append_event(
                session,
                aggregate_type="idempotency-test",
                aggregate_id=aggregate_id,
                aggregate_version=1,
                event_type="Created",
                payload={"value": "same"},
                idempotency_key=f"retry-{aggregate_id}",
            )
            session.commit()
            return event.event_id

    with ThreadPoolExecutor(max_workers=2) as pool:
        ids = list(pool.map(lambda _: append_retry(), range(2)))

    assert ids[0] == ids[1]


def test_postgres_skip_locked_prevents_double_claim(postgres_engine):
    aggregate_id = str(uuid4())
    with Session(postgres_engine) as setup:
        event = append_event(
            setup,
            aggregate_type="outbox-test",
            aggregate_id=aggregate_id,
            aggregate_version=1,
            event_type="Created",
            payload={},
            idempotency_key=f"outbox-event-{aggregate_id}",
        )
        enqueue_domain_event(
            setup,
            event_id=event.event_id,
            destination="concurrency-test",
            payload={"id": aggregate_id},
        )
        setup.commit()

    first = Session(postgres_engine)
    second = Session(postgres_engine)
    try:
        claimed_first = claim_domain_outbox(first, owner="worker-one", limit=1)
        claimed_second = claim_domain_outbox(second, owner="worker-two", limit=1)
        assert len(claimed_first) == 1
        assert claimed_second == []
        first.commit()
        second.rollback()
    finally:
        first.close()
        second.close()



def test_postgres_signal_reservation_serializes_same_symbol_across_workers(postgres_engine):
    """The transaction advisory lock must prevent two active trades for one symbol."""
    symbol = f"P2RACE{uuid4().hex[:10].upper()}"
    stamp = datetime.now(timezone.utc)
    signals = [
        Signal.create(
            symbol, "MOMENTUM_EXPLOSION", "CALL", "RACE_CALL",
            stamp, 100.0, {"test": "postgres_concurrency"},
        ),
        Signal.create(
            symbol, "HYBRID_CALL_PUT", "PUT", "RACE_PUT",
            stamp, 100.0, {"test": "postgres_concurrency"},
        ),
    ]
    barrier = Barrier(2)

    def reserve(signal):
        with Session(postgres_engine) as session:
            barrier.wait(timeout=10)
            return SignalRepository(session).save_with_alert(
                signal,
                body=f"test alert {signal.signal_id}",
                trade_state={"state": "ENTRY_ACTIVE", "entry": 100.0},
            )

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(reserve, signals))
        assert sorted(results) == [False, True]
    finally:
        ids = [signal.signal_id for signal in signals]
        with postgres_engine.begin() as connection:
            connection.execute(delete(OutboxRow).where(OutboxRow.alert_id.in_(ids)))
            connection.execute(delete(TradeRow).where(TradeRow.signal_id.in_(ids)))
            connection.execute(delete(SignalEventRow).where(SignalEventRow.signal_id.in_(ids)))
            connection.execute(delete(SignalRow).where(SignalRow.signal_id.in_(ids)))
