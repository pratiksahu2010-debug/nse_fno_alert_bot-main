import hashlib
import json
from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError

from .models import SignalRow, OutboxRow, TradeRow, RiskLevelRow, SignalEventRow


class SignalRepository:
    def __init__(self, session):
        self.s = session

    def _lock_symbol(self, symbol):
        """Serialize entry reservations per symbol on PostgreSQL without schema changes."""
        bind = self.s.get_bind()
        if bind.dialect.name != "postgresql":
            return
        digest = hashlib.blake2b(
            str(symbol).strip().upper().encode("utf-8"), digest_size=8
        ).digest()
        lock_key = int.from_bytes(digest, byteorder="big", signed=True)
        self.s.execute(
            text("SELECT pg_advisory_xact_lock(:lock_key)"),
            {"lock_key": lock_key},
        )

    def _has_active_trade(self, symbol):
        terminal = {"CLOSED", "INVALIDATED", "EXPIRED"}
        rows = self.s.execute(
            select(TradeRow.state_json)
            .join(SignalRow, TradeRow.signal_id == SignalRow.signal_id)
            .where(SignalRow.symbol == symbol)
        ).all()
        for (raw_state,) in rows:
            try:
                state = json.loads(raw_state)
                if not isinstance(state, dict) or state.get("state") not in terminal:
                    return True
            except (TypeError, ValueError):
                # Corrupt state must block new entries rather than permit overlap.
                return True
        return False

    def save_with_alert(
        self, signal, body, levels=None, trade_state=None,
        option_context_pending=False, option_context_timeout_seconds=180,
        daily_signal_cap=0, daily_signal_start=None, daily_signal_module=None,
    ):
        try:
            if trade_state is not None:
                # Transaction-scoped advisory lock closes the old read-then-write
                # race when multiple Render workers ever share the same database.
                self._lock_symbol(signal.symbol)
                if self._has_active_trade(signal.symbol):
                    self.s.rollback()
                    return False
                if daily_signal_cap and daily_signal_start is not None:
                    count = self.s.scalar(
                        select(func.count()).select_from(SignalRow).where(
                            SignalRow.symbol == signal.symbol,
                            SignalRow.module == (daily_signal_module or signal.module),
                            SignalRow.timestamp >= daily_signal_start,
                        )
                    ) or 0
                    if count >= int(daily_signal_cap):
                        self.s.rollback()
                        return False

            if self.s.get(SignalRow, signal.signal_id):
                self.s.rollback()
                return False

            row = SignalRow(
                signal_id=signal.signal_id, symbol=signal.symbol,
                module=signal.module, direction=signal.direction, setup=signal.setup,
                timestamp=signal.timestamp, entry=signal.entry,
                metadata_json=json.dumps(signal.metadata), relation=signal.relation,
            )
            self.s.add(row)
            self.s.flush()
            self.s.add(OutboxRow(
                alert_id=signal.signal_id,
                body=body,
                status="WAITING_CONTEXT" if option_context_pending else "PENDING",
                lease_until=(
                    datetime.now(timezone.utc) + timedelta(seconds=option_context_timeout_seconds)
                    if option_context_pending else None
                ),
            ))
            self.s.add(SignalEventRow(
                signal_id=signal.signal_id, event="SIGNAL_CREATED", payload_json="{}"
            ))
            if levels:
                self.s.add(RiskLevelRow(
                    signal_id=signal.signal_id, entry=levels["entry"],
                    stop_loss=levels["sl"], target_1=levels["tp1"],
                    target_2=levels["tp2"],
                ))
            if trade_state is not None:
                self.s.add(TradeRow(
                    signal_id=signal.signal_id, state_json=json.dumps(trade_state)
                ))
            self.s.commit()
            return True
        except IntegrityError:
            self.s.rollback()
            return False
