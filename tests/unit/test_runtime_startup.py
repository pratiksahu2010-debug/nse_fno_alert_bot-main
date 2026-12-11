import asyncio
import logging
from types import SimpleNamespace

import app.runtime as runtime_module
from app.runtime import LiveRuntime


class _BlockingService:
    def __init__(self, *args, **kwargs):
        self.stopped = False

    async def run(self):
        await asyncio.Event().wait()

    def stop(self):
        self.stopped = True


class _ShadowActors:
    def start(self):
        pass


class _EngineManager:
    active_engine_ids = ("MOMENTUM_EXPLOSION",)
    registered_engine_ids = ("MOMENTUM_EXPLOSION", "HYBRID_CALL_PUT")


def test_runtime_start_completes_and_logs_feed_instrument_count(monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger="app.runtime")
    monkeypatch.setattr(runtime_module, "UpstoxClient", lambda token: object())
    monkeypatch.setattr(runtime_module, "WebsocketManager", _BlockingService)
    monkeypatch.setattr(runtime_module, "DeliveryWorker", _BlockingService)

    runtime = object.__new__(LiveRuntime)
    runtime.settings = SimpleNamespace(
        upstox_access_token="test-token",
        websocket_stale_seconds=90,
        signal_tick_max_age_seconds=5,
    )
    runtime.universe = SimpleNamespace(version="test-universe", instruments=[{"instrument_key": "NSE_EQ|TEST"}])
    runtime.engine_manager = _EngineManager()
    runtime.Session = object()
    runtime.shadow_actors = _ShadowActors()
    runtime.option_tasks = set()
    runtime.tasks = []
    runtime.running = False

    async def prepare_feed():
        runtime.feed_instruments = [
            {"instrument_key": "NSE_EQ|TEST"},
            {"instrument_key": "NSE_INDEX|NIFTY"},
        ]

    async def noop():
        pass

    runtime._prepare_feed_instruments = prepare_feed
    runtime._warmup = noop
    runtime._expire_previous_session_trades = lambda: None
    runtime._restore_module_state = lambda: None
    runtime._recover_interrupted_option_context = lambda: None

    async def exercise():
        try:
            await runtime.start()
            assert runtime.running is True
            assert len(runtime.tasks) == 2
            assert "instruments=2" in caplog.text
        finally:
            for task in runtime.tasks:
                task.cancel()
            if runtime.tasks:
                await asyncio.gather(*runtime.tasks, return_exceptions=True)

    asyncio.run(exercise())
