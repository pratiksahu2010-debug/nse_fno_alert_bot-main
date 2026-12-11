from datetime import datetime, timedelta, timezone
import json

from sqlalchemy import create_engine, event, func, select
from sqlalchemy.orm import Session, sessionmaker

from app.database.connection import Base
from app.database.models import OutboxRow, SignalEventRow, SignalRow, TradeRow
from app.market_data.models import Candle
from app.runtime import LiveRuntime


def test_momentum_exit_signal_is_flushed_before_telegram_outbox_insert():
    engine = create_engine("sqlite+pysqlite:///:memory:")

    @event.listens_for(engine, "connect")
    def enable_foreign_keys(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    Base.metadata.create_all(engine)
    stamp = datetime(2026, 12, 7, 4, 50, tzinfo=timezone.utc)
    source_signal_id = "source-momentum-signal"
    with Session(engine) as session:
        session.add(SignalRow(
            signal_id=source_signal_id,
            symbol="RELIANCE",
            module="MOMENTUM_EXPLOSION",
            direction="CALL",
            setup="MOMENTUM_EXPANSION",
            timestamp=stamp,
            entry=100.0,
            metadata_json=json.dumps({"atr": 1.0}),
            relation="INDEPENDENT",
        ))
        session.add(TradeRow(
            signal_id=source_signal_id,
            state_json=json.dumps({
                "state": "ENTRY_ACTIVE",
                "entry": 100.0,
                "original_sl": 95.0,
                "trail_sl": 95.0,
                "tp1": 105.0,
                "tp2": 110.0,
                "tp1_hit": False,
            }),
        ))
        session.commit()

    runtime = object.__new__(LiveRuntime)
    runtime.Session = sessionmaker(bind=engine, expire_on_commit=False)
    runtime.settings = type("Settings", (), {"timezone": "Asia/Kolkata"})()
    runtime.universe = type("Universe", (), {
        "instruments": [{"symbol": "RELIANCE", "instrument_key": "NSE_EQ|RELIANCE"}]
    })()
    runtime.momentum = type("Momentum", (), {"params": {"ema_fast": 9}})()

    rows = []
    for index in range(10):
        start = stamp + timedelta(minutes=5 * index)
        end = start + timedelta(minutes=5)
        close = 94.0 if index == 9 else 100.0
        rows.append(Candle(
            instrument_key="NSE_EQ|RELIANCE",
            start=start,
            end=end,
            open=100.0,
            high=101.0,
            low=94.0 if index == 9 else 99.0,
            close=close,
            volume=1000.0,
        ))

    import asyncio
    asyncio.run(LiveRuntime._manage_trades(runtime, rows[-1], rows))

    with Session(engine) as session:
        exit_signals = session.scalars(
            select(SignalRow).where(SignalRow.module == "MOMENTUM_EXPLOSION_EXIT")
        ).all()
        assert len(exit_signals) == 1
        exit_signal = exit_signals[0]
        outbox = session.scalar(
            select(OutboxRow).where(OutboxRow.alert_id == exit_signal.signal_id)
        )
        assert outbox is not None
        assert "SL_HIT" in outbox.body
        assert source_signal_id in outbox.body
        assert session.scalar(
            select(func.count()).select_from(SignalEventRow).where(
                SignalEventRow.signal_id == source_signal_id,
                SignalEventRow.event == "SL_HIT",
            )
        ) == 1

    engine.dispose()


def test_old_intraday_signal_expires_with_explicit_no_fill_alert():
    engine = create_engine("sqlite+pysqlite:///:memory:")

    @event.listens_for(engine, "connect")
    def enable_foreign_keys(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    Base.metadata.create_all(engine)
    signal_stamp = datetime(2026, 12, 4, 8, 40, tzinfo=timezone.utc)
    source_signal_id = "old-momentum-signal"
    with Session(engine) as session:
        session.add(SignalRow(
            signal_id=source_signal_id,
            symbol="RELIANCE",
            module="MOMENTUM_EXPLOSION",
            direction="CALL",
            setup="MOMENTUM_EXPANSION",
            timestamp=signal_stamp,
            entry=100.0,
            metadata_json=json.dumps({"atr": 1.0}),
            relation="INDEPENDENT",
        ))
        session.add(TradeRow(
            signal_id=source_signal_id,
            state_json=json.dumps({
                "state": "TRAILING_ACTIVE",
                "entry": 100.0,
                "original_sl": 95.0,
                "trail_sl": 102.0,
                "tp1": 105.0,
                "tp2": 110.0,
                "tp1_hit": True,
            }),
        ))
        session.commit()

    runtime = object.__new__(LiveRuntime)
    runtime.Session = sessionmaker(bind=engine, expire_on_commit=False)
    runtime.settings = type("Settings", (), {"timezone": "Asia/Kolkata"})()
    runtime.universe = type("Universe", (), {
        "instruments": [{"symbol": "RELIANCE", "instrument_key": "NSE_EQ|RELIANCE"}]
    })()

    rows = []
    first_start = datetime(2026, 12, 7, 4, 0, tzinfo=timezone.utc)
    for index in range(10):
        start = first_start + timedelta(minutes=5 * index)
        end = start + timedelta(minutes=5)
        rows.append(Candle(
            instrument_key="NSE_EQ|RELIANCE",
            start=start,
            end=end,
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.0,
            volume=1000.0,
        ))

    import asyncio
    asyncio.run(LiveRuntime._manage_trades(runtime, rows[-1], rows))

    with Session(engine) as session:
        trade = session.get(TradeRow, source_signal_id)
        assert json.loads(trade.state_json)["state"] == "EXPIRED"
        assert session.scalar(
            select(func.count()).select_from(SignalEventRow).where(
                SignalEventRow.signal_id == source_signal_id,
                SignalEventRow.event == "SESSION_EXPIRED",
            )
        ) == 1
        exit_signal = session.scalar(
            select(SignalRow).where(
                SignalRow.module == "MOMENTUM_EXPLOSION_EXIT",
                SignalRow.setup == "SESSION_EXPIRED",
            )
        )
        assert exit_signal is not None
        outbox = session.scalar(
            select(OutboxRow).where(OutboxRow.alert_id == exit_signal.signal_id)
        )
        assert outbox is not None
        assert "no exit fill was recorded" in outbox.body
        assert "Exit reference" not in outbox.body

    engine.dispose()


def test_startup_reconciliation_expires_old_session_without_waiting_for_ticks():
    engine = create_engine("sqlite+pysqlite:///:memory:")

    @event.listens_for(engine, "connect")
    def enable_foreign_keys(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    Base.metadata.create_all(engine)
    old_stamp = datetime(2026, 12, 4, 8, 40, tzinfo=timezone.utc)
    today_stamp = datetime(2026, 12, 7, 6, 0, tzinfo=timezone.utc)
    with Session(engine) as session:
        for signal_id, stamp, symbol in (
            ("old-session-trade", old_stamp, "BHEL"),
            ("same-session-trade", today_stamp, "RELIANCE"),
        ):
            session.add(SignalRow(
                signal_id=signal_id,
                symbol=symbol,
                module="MOMENTUM_EXPLOSION",
                direction="CALL",
                setup="MOMENTUM_EXPANSION",
                timestamp=stamp,
                entry=100.0,
                metadata_json="{}",
                relation="INDEPENDENT",
            ))
            session.add(TradeRow(
                signal_id=signal_id,
                state_json=json.dumps({
                    "state": "TRAILING_ACTIVE",
                    "entry": 100.0,
                    "original_sl": 95.0,
                    "trail_sl": 102.0,
                    "tp1": 105.0,
                    "tp2": 110.0,
                    "tp1_hit": True,
                }),
            ))
        session.commit()

    runtime = object.__new__(LiveRuntime)
    runtime.Session = sessionmaker(bind=engine, expire_on_commit=False)
    runtime.settings = type("Settings", (), {"timezone": "Asia/Kolkata"})()
    now = datetime(2026, 12, 7, 7, 10, tzinfo=timezone.utc)

    assert runtime._expire_previous_session_trades(now=now) == 1
    # Re-running startup reconciliation must not create duplicate exit signals.
    assert runtime._expire_previous_session_trades(now=now) == 0

    with Session(engine) as session:
        old_trade = session.get(TradeRow, "old-session-trade")
        same_day_trade = session.get(TradeRow, "same-session-trade")
        assert json.loads(old_trade.state_json)["state"] == "EXPIRED"
        assert json.loads(same_day_trade.state_json)["state"] == "TRAILING_ACTIVE"
        assert session.scalar(
            select(func.count()).select_from(SignalEventRow).where(
                SignalEventRow.signal_id == "old-session-trade",
                SignalEventRow.event == "SESSION_EXPIRED",
            )
        ) == 1
        exit_signal = session.scalar(
            select(SignalRow).where(
                SignalRow.symbol == "BHEL",
                SignalRow.module == "MOMENTUM_EXPLOSION_EXIT",
                SignalRow.setup == "SESSION_EXPIRED",
            )
        )
        assert exit_signal is not None
        assert exit_signal.metadata_json.find('"no_exit_fill_recorded": true') >= 0
        outbox = session.scalar(
            select(OutboxRow).where(OutboxRow.alert_id == exit_signal.signal_id)
        )
        assert outbox is not None
        assert "no exit fill was recorded" in outbox.body
        assert "Exit reference" not in outbox.body
        assert session.scalar(
            select(func.count()).select_from(OutboxRow)
        ) == 1

    engine.dispose()
