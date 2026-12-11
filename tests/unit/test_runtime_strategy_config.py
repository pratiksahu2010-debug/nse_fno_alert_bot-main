from types import SimpleNamespace

from app.runtime import _build_momentum_strategy


def test_live_momentum_strategy_uses_specified_application_thresholds():
    settings = SimpleNamespace(
        ema_fast=9,
        ema_slow=21,
        atr_period=14,
        structure_lookback=6,
        relative_volume_threshold=1.8,
        atr_expansion_threshold=1.0,
        momentum_entry_cutoff="14:45",
        momentum_cooldown_minutes=30,
        adx_min=22.0,
        momentum_min_score=0,
        timezone="Asia/Kolkata",
        option_max_spread_pct=2.0,
        option_min_volume=1000,
        option_min_open_interest=5000,
    )

    strategy = _build_momentum_strategy(settings)

    assert strategy.params["ema_fast"] == 9
    assert strategy.params["ema_slow"] == 21
    assert strategy.params["atr_period"] == 14
    assert strategy.params["box_lookback"] == 6
    assert strategy.params["rvol_min"] == 1.8
    assert strategy.params["entry_end"] == "14:45"
    assert strategy.params["cooldown_minutes"] == 30
    assert strategy.params["adx_min"] == 22.0
    assert strategy.params["min_score"] == 0
    assert strategy.params["timezone"] == "Asia/Kolkata"
    assert strategy.params["option_max_spread_pct"] == 2.0
    assert strategy.params["option_min_volume"] == 1000
    assert strategy.params["option_min_open_interest"] == 5000
