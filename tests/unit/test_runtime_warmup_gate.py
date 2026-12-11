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
