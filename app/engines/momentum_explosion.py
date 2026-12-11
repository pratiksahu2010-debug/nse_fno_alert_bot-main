"""Adapter exposing the existing Momentum Explosion strategy to EngineManager.

The strategy remains a pure, completed-5m-candle evaluator. Market feed,
option enrichment, persistence, alert delivery and trade lifecycle stay in
runtime adapters and are not coupled to this engine.
"""
from __future__ import annotations
from typing import Any


class MomentumExplosionEngine:
    engine_id = "MOMENTUM_EXPLOSION"
    enabled = True

    def __init__(self, strategy: Any, enabled: bool = True):
        self.strategy = strategy
        self.enabled = bool(enabled)
        self._active_signals: dict[str, Any] = {}
        self._resolved_options: dict[str, dict[str, Any]] = {}

    def on_tick(self, tick: Any, market_context: dict[str, Any] | None = None) -> None:
        callback = getattr(self.strategy, "confirm_tick", None)
        return callback(tick) if callable(callback) else None

    def arm_tick_confirmation(self, signal: Any, instrument_key: str) -> None:
        callback = getattr(self.strategy, "arm_tick_confirmation", None)
        if callable(callback):
            callback(signal, instrument_key)

    def on_candle_close(self, candle: Any, history: Any, context: dict[str, Any]) -> Any:
        symbol = context["symbol"]
        import inspect
        kwargs = {
            "index_df": context.get("index_df"),
            "gap_pct": context.get("gap_pct"),
            "previous_day_high": context.get("previous_day_high"),
            "previous_day_low": context.get("previous_day_low"),
            "stock_change_pct": context.get("stock_change_pct"),
            "nifty_change_pct": context.get("nifty_change_pct"),
            "is_index": context.get("is_index"),
        }
        parameters = inspect.signature(self.strategy.evaluate).parameters
        if not any(p.kind == inspect.Parameter.VAR_KEYWORD for p in parameters.values()):
            kwargs = {key: value for key, value in kwargs.items() if key in parameters}
        signal = self.strategy.evaluate(symbol, history, **kwargs)
        # Candidates are not active until the runtime atomically persists them.
        return signal

    def on_option_resolved(self, signal: Any, contract: dict[str, Any]) -> None:
        if signal is None or not isinstance(contract, dict):
            return
        self._resolved_options[signal.signal_id] = dict(contract)
        signal.metadata["option_contract"] = dict(contract)

    def mark_persisted(self, signal: Any) -> None:
        self.strategy.mark_persisted(signal)
        self._active_signals[signal.signal_id] = signal

    def restore_active(self, signal: Any) -> None:
        """Restore a persisted open trade into the engine lifecycle registry."""
        if signal is None:
            return
        self._active_signals[signal.signal_id] = signal
        contract = getattr(signal, "metadata", {}).get("option_contract")
        if isinstance(contract, dict):
            self._resolved_options[signal.signal_id] = dict(contract)

    def mark_closed(self, signal_id: str, closed_at=None) -> None:
        signal = self._active_signals.pop(signal_id, None)
        self._resolved_options.pop(signal_id, None)
        callback = getattr(self.strategy, "mark_closed", None)
        if signal is not None and callable(callback):
            callback(signal, closed_at)

    def get_active_signals(self) -> list[Any]:
        return list(self._active_signals.values())
