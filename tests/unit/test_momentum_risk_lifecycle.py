import pytest

from app.risk.trade_manager import (
    TradeState,
    momentum_chandelier_stop,
    momentum_exit_reason,
)


@pytest.mark.parametrize(
    "direction,entry,stop,tp1,tp2,high,low,expected_stop",
    [
        ("CALL", 100.0, 95.0, 105.0, 110.0, 106.0, 101.0, 100.0),
        ("PUT", 100.0, 105.0, 95.0, 90.0, 99.0, 94.0, 100.0),
    ],
)
def test_tp1_moves_stop_to_breakeven_for_both_directions(
    direction, entry, stop, tp1, tp2, high, low, expected_stop
):
    state = TradeState(entry=entry, stop=stop, direction=direction)
    assert state.on_candle(high, low, tp1, tp2) == ["TP1_HIT"]
    assert state.tp1_hit is True
    assert state.status == "BREAKEVEN_ACTIVE"
    assert state.stop == expected_stop


@pytest.mark.parametrize(
    "direction,entry,stop,tp1,tp2,high,low",
    [
        ("CALL", 100.0, 95.0, 105.0, 110.0, 112.0, 94.0),
        ("PUT", 100.0, 105.0, 95.0, 90.0, 106.0, 88.0),
    ],
)
def test_stop_has_priority_when_same_candle_also_crosses_tp1(
    direction, entry, stop, tp1, tp2, high, low
):
    state = TradeState(entry=entry, stop=stop, direction=direction)
    assert state.on_candle(high, low, tp1, tp2) == ["SL_HIT"]
    assert state.status == "CLOSED"
    assert state.tp1_hit is False


@pytest.mark.parametrize(
    "direction,entry,stop,tp1,tp2,high,low,swing,expected_stop",
    [
        ("CALL", 100.0, 95.0, 105.0, 110.0, 104.0, 102.0, 103.0, 103.0),
        ("PUT", 100.0, 105.0, 95.0, 90.0, 98.0, 96.0, 97.0, 97.0),
    ],
)
def test_trailing_stop_ratchets_toward_profit_for_both_directions(
    direction, entry, stop, tp1, tp2, high, low, swing, expected_stop
):
    state = TradeState(
        status="BREAKEVEN_ACTIVE",
        tp1_hit=True,
        stop=entry,
        entry=entry,
        direction=direction,
        original_stop=stop,
    )
    assert state.on_candle(high, low, tp1, tp2, swing=swing) == []
    assert state.stop == expected_stop
    assert state.status == "TRAILING_ACTIVE"


def test_tp2_closes_after_tp1_on_a_later_candle():
    call = TradeState(
        status="BREAKEVEN_ACTIVE", tp1_hit=True, stop=100.0,
        entry=100.0, direction="CALL", original_stop=95.0,
    )
    put = TradeState(
        status="BREAKEVEN_ACTIVE", tp1_hit=True, stop=100.0,
        entry=100.0, direction="PUT", original_stop=105.0,
    )
    assert call.on_candle(111.0, 101.0, 105.0, 110.0) == ["TP2_HIT"]
    assert put.on_candle(99.0, 89.0, 95.0, 90.0) == ["TP2_HIT"]
    assert call.status == put.status == "CLOSED"


@pytest.mark.parametrize(
    "direction,closes,ema9",
    [
        ("CALL", [102.0, 101.0], 101.5),
        ("PUT", [98.0, 99.0], 98.5),
    ],
)
def test_ema9_close_exit_is_directional(direction, closes, ema9):
    assert momentum_exit_reason(
        direction, closes, ema9, [1.5, 1.4], weak_bars=2
    ) == "EMA9_CLOSE_EXIT"


@pytest.mark.parametrize(
    "direction,closes",
    [
        ("CALL", [103.0, 102.0, 101.0]),
        ("PUT", [97.0, 98.0, 99.0]),
    ],
)
def test_rvol_fade_requires_two_weakening_bars_and_low_rvol(direction, closes):
    assert momentum_exit_reason(
        direction, closes, 100.0, [0.8, 0.7], weak_bars=2, weak_rvol=1.0
    ) == "RVOL_MOMENTUM_FADE_EXIT"


def test_rvol_fade_does_not_exit_without_both_price_and_volume_confirmation():
    assert momentum_exit_reason(
        "CALL", [103.0, 102.0, 101.0], 99.0, [0.8, 1.1],
        weak_bars=2, weak_rvol=1.0,
    ) is None
    assert momentum_exit_reason(
        "CALL", [103.0, 102.5, 102.7], 99.0, [0.8, 0.7],
        weak_bars=2, weak_rvol=1.0,
    ) is None


@pytest.mark.parametrize(
    "direction,highs,lows,atr_value,multiple,expected",
    [
        ("CALL", [105.0, 108.0, 107.0], [102.0, 103.0, 104.0], 2.0, 2.0, 104.0),
        ("PUT", [98.0, 97.0, 96.0], [95.0, 93.0, 94.0], 2.0, 2.0, 97.0),
    ],
)
def test_chandelier_level_uses_highest_high_or_lowest_low(
    direction, highs, lows, atr_value, multiple, expected
):
    assert momentum_chandelier_stop(
        direction, highs, lows, atr_value, multiple
    ) == expected


def test_terminal_trade_state_cannot_emit_more_events():
    for status in ("CLOSED", "INVALIDATED", "EXPIRED"):
        state = TradeState(
            status=status, entry=100.0, stop=95.0, direction="CALL"
        )
        assert state.on_candle(120.0, 90.0, 105.0, 110.0) == []
