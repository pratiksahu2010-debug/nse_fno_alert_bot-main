from datetime import datetime, timezone, timedelta

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.database.connection import Base
from app.database.models import OutboxRow
from app.alerts.outbox import Outbox


def test_lease_can_be_renewed_only_by_current_unexpired_owner():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as session:
            session.add(OutboxRow(alert_id="alert-1", body="test"))
            session.commit()
            row = Outbox(session).lease("worker", seconds=60)
            token = row.lease_owner
            row_id = row.id
            old_expiry = row.lease_until
            assert Outbox(session).renew(row_id, token, seconds=120) is True
            assert row.lease_until > old_expiry
            assert Outbox(session).renew(row_id, "other-worker", seconds=60) is False
            row.lease_until = datetime.now(timezone.utc) - timedelta(seconds=1)
            session.commit()
            assert Outbox(session).renew(row_id, token, seconds=60) is False
    finally:
        engine.dispose()



def test_completion_and_failure_require_current_unexpired_lease_owner():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with Session(engine) as session:
            session.add(OutboxRow(alert_id="alert-2", body="test"))
            session.commit()
            row = Outbox(session).lease("worker")
            row_id = row.id
            token = row.lease_owner
            assert Outbox(session).complete(row_id, "wrong-worker") is False
            assert Outbox(session).complete(row_id, token) is True
            assert row.status == "SENT"

            session.add(OutboxRow(alert_id="alert-3", body="test"))
            session.commit()
            second = Outbox(session).lease("worker")
            second_id = second.id
            second_token = second.lease_owner
            second.lease_until = datetime.now(timezone.utc) - timedelta(seconds=1)
            session.commit()
            assert Outbox(session).complete(second_id, second_token) is False
            assert Outbox(session).fail(second_id, second_token, "expired") is False
    finally:
        engine.dispose()
