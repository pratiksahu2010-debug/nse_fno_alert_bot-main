from datetime import datetime, timezone
from types import SimpleNamespace

from app.strategies.orb_gap import ORBGapStrategy


def test_orb_failed_gap_reversal_and_quality_metadata():
    strategy = ORBGapStrategy(min_quality_score=70)
    candle = SimpleNamespace(open=99, close=98, high=99, low=97, end=datetime(2026, 1, 1, 4, 45, tzinfo=timezone.utc))
    signal = strategy.evaluate("ABC", 102, 100, 101, 99, candle, candle.end, vwap=99, rvol=2.0)
    assert signal.direction == "PUT" and signal.setup == "FAILED_GAP_REVERSAL"
    assert signal.metadata["orb_quality_score"] == 70
    assert signal.metadata["orb_volume_confirmed"] is True


def test_orb_quality_score_marks_missing_confirmations_as_unknown():
    strategy = ORBGapStrategy(min_quality_score=55)
    candle = SimpleNamespace(open=100, close=102, high=103, low=99, end=datetime(2026, 1, 1, 4, 45, tzinfo=timezone.utc))
    signal = strategy.evaluate("ABC", 100, 100, 101, 99, candle, candle.end)
    assert signal.metadata["orb_quality_score"] == 55
    assert signal.metadata["orb_vwap_aligned"] is None
    assert signal.metadata["orb_volume_confirmed"] is None



def test_default_orb_quality_gate_rejects_weak_confirmation_score():
    strategy = ORBGapStrategy()
    candle = SimpleNamespace(
        open=99, close=98, high=99, low=97,
        end=datetime(2026, 1, 1, 4, 45, tzinfo=timezone.utc),
    )
    # A failed-gap reversal with only VWAP and RVOL confirmation scores 70.
    assert strategy.evaluate(
        "ABC", 102, 100, 101, 99, candle, candle.end, vwap=99, rvol=2.0
    ) is None


def test_default_orb_quality_gate_accepts_full_confluence():
    strategy = ORBGapStrategy()
    candle = SimpleNamespace(
        open=99.5, close=97.2, high=100, low=97,
        end=datetime(2026, 1, 1, 4, 45, tzinfo=timezone.utc),
    )
    signal = strategy.evaluate(
        "ABC", 98, 100, 101, 99, candle, candle.end, vwap=99, rvol=2.0
    )
    assert signal is not None
    assert signal.direction == "PUT"
    assert signal.metadata["orb_quality_score"] == 100
