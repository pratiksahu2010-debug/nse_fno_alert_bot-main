"""Registry and dispatcher for independent signal engines."""
from __future__ import annotations
from typing import Any, Iterable


class EngineManager:
    def __init__(self, engines: Iterable[Any]):
        self._engines: dict[str, Any] = {}
        for engine in engines:
            self.register(engine)

    def register(self, engine: Any) -> None:
        """Register one independent engine; duplicate IDs fail closed."""
        engine_id = getattr(engine, "engine_id", None)
        if not isinstance(engine_id, str) or not engine_id.strip():
            raise ValueError("Every engine must have a unique, non-empty engine_id")
        if engine_id in self._engines:
            raise ValueError(f"Engine ID already registered: {engine_id}")
        required = ("on_tick", "on_candle_close", "on_option_resolved", "get_active_signals")
        missing = [name for name in required if not callable(getattr(engine, name, None))]
        if missing:
            raise TypeError(f"Engine {engine_id} is missing hooks: {', '.join(missing)}")
        self._engines[engine_id] = engine

    def is_enabled(self, engine_id: str) -> bool:
        engine = self._engines.get(engine_id)
        return bool(engine is not None and getattr(engine, "enabled", False))

    @property
    def active_engine_ids(self) -> tuple[str, ...]:
        return tuple(engine_id for engine_id, engine in self._engines.items()
                     if getattr(engine, "enabled", False))

    @property
    def registered_engine_ids(self) -> tuple[str, ...]:
        return tuple(self._engines)

    def on_tick(self, tick: Any, market_context: dict[str, Any] | None = None) -> list[Any]:
        ready = []
        for engine in self._engines.values():
            if getattr(engine, "enabled", False):
                signal = engine.on_tick(tick, market_context)
                if signal is not None:
                    ready.append(signal)
        return ready

    def on_candle_close(self, candle: Any, history: Any, context: dict[str, Any]) -> list[Any]:
        signals = []
        for engine in self._engines.values():
            if not getattr(engine, "enabled", False):
                continue
            signal = engine.on_candle_close(candle, history, context)
            if signal is not None:
                signals.append(signal)
        return signals

    def restore_active(self, signal: Any) -> None:
        """Rehydrate an open persisted trade without resetting strategy cooldowns."""
        engine = self._engines.get(getattr(signal, "module", ""))
        callback = getattr(engine, "restore_active", None) if engine is not None else None
        if getattr(engine, "enabled", False) and callable(callback):
            callback(signal)

    def mark_persisted(self, signal: Any) -> None:
        engine = self._engines.get(getattr(signal, "module", ""))
        callback = getattr(engine, "mark_persisted", None) if engine is not None else None
        if getattr(engine, "enabled", False) and callable(callback):
            callback(signal)

    def mark_closed(
        self, signal: Any, engine_id: str | None = None, closed_at: Any = None
    ) -> None:
        owner = engine_id or getattr(signal, "module", "")
        engine = self._engines.get(owner)
        callback = getattr(engine, "mark_closed", None) if engine is not None else None
        if getattr(engine, "enabled", False) and callable(callback):
            callback(getattr(signal, "signal_id", signal), closed_at=closed_at)

    def on_option_resolved(self, signal: Any, contract: dict[str, Any]) -> None:
        engine = self._engines.get(getattr(signal, "module", ""))
        if engine is not None and getattr(engine, "enabled", False):
            engine.on_option_resolved(signal, contract)

    def get_active_signals(self) -> list[Any]:
        return [signal for engine in self._engines.values()
                if getattr(engine, "enabled", False)
                for signal in engine.get_active_signals()]
