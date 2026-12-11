"""Independent adapter for the legacy Hybrid CALL/PUT strategy."""
from __future__ import annotations
from typing import Any


class HybridCallPutEngine:
    engine_id = "HYBRID_CALL_PUT"

    def __init__(self, strategy: Any, enabled: bool = True):
        self.strategy = strategy
        self.enabled = bool(enabled)
        self._active_signals: dict[str, Any] = {}

    def on_tick(self, tick: Any, market_context: dict[str, Any] | None = None) -> None:
        return None

    def on_candle_close(self, candle: Any, history: Any, context: dict[str, Any]) -> Any:
        if not self.enabled or not context.get("symbol"):
            return None
        return self.strategy.evaluate(
            context["symbol"], history,
            call_guarded=False,  # guard is applied as audit-only persistence in runtime
        )

    def on_option_resolved(self, signal: Any, contract: dict[str, Any]) -> None:
        if signal is not None and isinstance(contract, dict):
            signal.metadata["option_contract"] = dict(contract)

    def mark_persisted(self, signal: Any) -> None:
        callback = getattr(self.strategy, "mark_persisted", None)
        if callable(callback):
            callback(signal)
        self._active_signals[signal.signal_id] = signal

    def restore_active(self, signal: Any) -> None:
        """Restore a persisted open trade into the engine lifecycle registry."""
        if signal is not None:
            self._active_signals[signal.signal_id] = signal

    def mark_closed(self, signal_id: str, closed_at=None) -> None:
        signal = self._active_signals.pop(signal_id, None)
        callback = getattr(self.strategy, "mark_closed", None)
        if signal is not None and callable(callback):
            callback(signal, closed_at)

    def get_active_signals(self) -> list[Any]:
        return list(self._active_signals.values())
