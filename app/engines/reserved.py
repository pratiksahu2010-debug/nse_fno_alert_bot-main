"""Disabled placeholder for the user's future second engine."""
from __future__ import annotations
from typing import Any


class ReservedEngine:
    engine_id = "ENGINE_2_RESERVED"
    enabled = False

    def on_tick(self, tick: Any, market_context: dict[str, Any] | None = None) -> None:
        return None

    def on_candle_close(self, candle: Any, history: Any, context: dict[str, Any]) -> None:
        return None

    def on_option_resolved(self, signal: Any, contract: dict[str, Any]) -> None:
        return None

    def get_active_signals(self) -> list[Any]:
        return []
