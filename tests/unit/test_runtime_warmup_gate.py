from types import SimpleNamespace

from app.runtime import LiveRuntime


def make_runtime(history, day_refs):
    runtime = LiveRuntime.__new__(LiveRuntime)
    runtime.universe = SimpleNamespace(
        instruments=[
            {"instrument_key": "NSE_EQ|AAA"},
            {"instrument_key": "NSE_EQ|BBB"},
            {"instrument_key": "NSE_EQ|CCC"},
        ]
    )
    runtime.hist = history
    runtime.day_refs = day_refs
    return runtime


def test_warmup_missing_keys_requires_history_and_previous_close():
    runtime = make_runtime(
        {
            "NSE_EQ|AAA": [object()],
            "NSE_EQ|BBB": [object()],
            "NSE_EQ|CCC": [],
        },
        {
            "NSE_EQ|AAA": {"previous_close": 100.0},
            "NSE_EQ|BBB": {},
            "NSE_EQ|CCC": {"previous_close": 300.0},
        },
    )

    assert runtime._warmup_missing_keys() == ["NSE_EQ|BBB", "NSE_EQ|CCC"]


def test_warmup_missing_keys_is_empty_when_all_symbols_have_context():
    runtime = make_runtime(
        {
            "NSE_EQ|AAA": [object()],
            "NSE_EQ|BBB": [object()],
            "NSE_EQ|CCC": [object()],
        },
        {
            "NSE_EQ|AAA": {"previous_close": 100.0},
            "NSE_EQ|BBB": {"previous_close": 200.0},
            "NSE_EQ|CCC": {"previous_close": 300.0},
        },
    )

    assert runtime._warmup_missing_keys() == []

from datetime import datetime, timedelta, timezone


def test_previous_close_rolls_forward_from_latest_prior_session():
    runtime = LiveRuntime.__new__(LiveRuntime)
    runtime.settings = SimpleNamespace(timezone="Asia/Kolkata")
    key = "NSE_EQ|AAA"
    previous_day = datetime(2026, 11, 27, 9, 15, tzinfo=timezone.utc)
    current_day = datetime(2026, 11, 28, 9, 15, tzinfo=timezone.utc)
    older = SimpleNamespace(
        end=previous_day + timedelta(minutes=5), close=100.0
    )
    latest_prior = SimpleNamespace(
        end=previous_day + timedelta(hours=6), close=123.45
    )
    current = SimpleNamespace(
        end=current_day + timedelta(minutes=5), close=125.0
    )
    runtime.hist = {key: [older, latest_prior, current]}
    runtime.day_refs = {key: {"previous_close": 99.0}}

    runtime._refresh_previous_close_from_history(
        key, datetime(2026, 11, 28, 4, 0, tzinfo=timezone.utc)
    )

    assert runtime.day_refs[key]["previous_close"] == 123.45



def test_missing_five_minute_warmup_context_gates_new_strategy_evaluation():
    import asyncio
    from datetime import datetime, timezone

    runtime = LiveRuntime.__new__(LiveRuntime)
    key = "NSE_EQ|AAA"
    candle = SimpleNamespace(
        instrument_key=key,
        start=datetime(2026, 12, 11, 9, 15, tzinfo=timezone.utc),
        end=datetime(2026, 12, 11, 9, 20, tzinfo=timezone.utc),
    )
    managed = []
    evaluated = []
    runtime._begin_strategy_diagnostic_window = lambda _end: None
    runtime.session_context_blocked_keys = set()
    runtime._accept_live_five_candle = lambda _candle: True
    runtime._remember_session_open = lambda _candle: None
    runtime._refresh_previous_close_from_history = lambda _key, _now: None
    runtime.hist = {key: [candle]}
    runtime.spot_reference_keys = set()
    runtime.warmup_blocked_keys = {key}

    async def manage(_candle, _rows):
        managed.append(_candle)

    runtime._manage_trades = manage
    runtime._record_strategy_result = lambda strategy, signal, reason: evaluated.append(
        (strategy, signal, reason)
    )

    asyncio.run(runtime._on_five(candle))

    assert managed == [candle]  # existing paper-trade management remains active
    assert evaluated == [
        ("MOMENTUM_EXPLOSION", None, "WARMUP_CONTEXT_UNAVAILABLE"),
        ("HYBRID_CALL_PUT", None, "WARMUP_CONTEXT_UNAVAILABLE"),
    ]
