from datetime import datetime, timezone

from app.signals.arbiter import SignalArbiter
from app.signals.models import Signal


def candidate(module, direction, entry=100.0):
    return Signal.create(
        "RELIANCE", module, direction, "TEST",
        datetime(2026, 12, 10, 5, 0, tzinfo=timezone.utc),
        entry, {"sl": entry - 2 if direction == "CALL" else entry + 2,
                "target": entry + 4 if direction == "CALL" else entry - 4},
    )


def test_single_engine_candidate_is_allowed_without_changing_levels():
    signal = candidate("MOMENTUM_EXPLOSION", "CALL")
    decision = SignalArbiter().resolve([signal])
    assert decision.signal is signal
    assert decision.blocked_reason is None
    assert signal.relation == "INDEPENDENT"
    assert signal.metadata["confluence"] is False


def test_same_direction_candidates_become_one_confluence_signal():
    momentum = candidate("MOMENTUM_EXPLOSION", "CALL", 100)
    hybrid = candidate("HYBRID_CALL_PUT", "CALL", 101)
    decision = SignalArbiter().resolve([hybrid, momentum])
    assert decision.signal is momentum
    assert decision.confluence is True
    assert momentum.relation == "CONFLUENCE"
    assert momentum.entry == 100
    assert momentum.metadata["engine_votes"][1]["entry"] == 101
    assert set(momentum.metadata["confluence_engines"]) == {
        "MOMENTUM_EXPLOSION", "HYBRID_CALL_PUT"
    }


def test_opposing_candidates_are_blocked_without_selecting_a_winner():
    decision = SignalArbiter().resolve([
        candidate("MOMENTUM_EXPLOSION", "CALL"),
        candidate("HYBRID_CALL_PUT", "PUT"),
    ])
    assert decision.signal is None
    assert decision.blocked_reason == "OPPOSING_ENGINE_CONFLICT"


def test_any_existing_active_trade_blocks_new_engine_candidates():
    decision = SignalArbiter().resolve(
        [candidate("HYBRID_CALL_PUT", "PUT")],
        has_active_trade=True,
    )
    assert decision.signal is None
    assert decision.blocked_reason == "ACTIVE_TRADE_FOR_SYMBOL"


def test_candidates_for_different_symbols_fail_closed():
    first = candidate("MOMENTUM_EXPLOSION", "CALL")
    second = candidate("HYBRID_CALL_PUT", "CALL")
    second.symbol = "TCS"
    decision = SignalArbiter().resolve([first, second])
    assert decision.signal is None
    assert decision.blocked_reason == "CANDIDATE_SYMBOL_MISMATCH"


def test_invalid_direction_fails_closed():
    signal = candidate("MOMENTUM_EXPLOSION", "CALL")
    signal.direction = "LONG"
    decision = SignalArbiter().resolve([signal])
    assert decision.signal is None
    assert decision.blocked_reason == "INVALID_DIRECTION"
