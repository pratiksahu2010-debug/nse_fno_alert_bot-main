"""Shared controller for independently evaluated signal engines.

The arbiter does not change strategy rules or risk levels. It only chooses
whether a candidate may become the single paper signal for a symbol.
"""
from dataclasses import dataclass
from typing import Any, Iterable


@dataclass(frozen=True)
class ArbitrationDecision:
    signal: Any | None
    blocked_reason: str | None = None
    confluence: bool = False


class SignalArbiter:
    """Allow one candidate per symbol; combine agreement and reject disagreement."""

    PRIORITY = {"MOMENTUM_EXPLOSION": 0, "HYBRID_CALL_PUT": 1}

    def resolve(
        self,
        candidates: Iterable[Any],
        *,
        has_active_trade: bool = False,
    ) -> ArbitrationDecision:
        items = list(candidates or ())
        if not items:
            return ArbitrationDecision(None)
        if has_active_trade:
            return ArbitrationDecision(None, "ACTIVE_TRADE_FOR_SYMBOL")

        symbols = {getattr(item, "symbol", None) for item in items}
        directions = {getattr(item, "direction", None) for item in items}
        if len(symbols) != 1 or None in symbols:
            return ArbitrationDecision(None, "CANDIDATE_SYMBOL_MISMATCH")
        if not directions.issubset({"CALL", "PUT"}):
            return ArbitrationDecision(None, "INVALID_DIRECTION")
        if len(directions) > 1:
            return ArbitrationDecision(None, "OPPOSING_ENGINE_CONFLICT")

        ordered = sorted(
            items,
            key=lambda item: self.PRIORITY.get(getattr(item, "module", ""), 99),
        )
        selected = ordered[0]
        if len(ordered) == 1:
            selected.relation = "INDEPENDENT"
            selected.metadata = dict(getattr(selected, "metadata", {}) or {})
            selected.metadata["engine_votes"] = [self._vote(selected)]
            selected.metadata["confluence"] = False
            return ArbitrationDecision(selected)

        # Keep the primary engine's entry/SL/target untouched. Store every
        # engine's original proposal for audit and later comparative analytics.
        selected.metadata = dict(getattr(selected, "metadata", {}) or {})
        selected.metadata["engine_votes"] = [self._vote(item) for item in ordered]
        selected.metadata["confluence"] = True
        selected.metadata["confluence_engines"] = [
            getattr(item, "module", "UNKNOWN") for item in ordered
        ]
        selected.relation = "CONFLUENCE"
        return ArbitrationDecision(selected, confluence=True)

    @staticmethod
    def _vote(signal: Any) -> dict:
        metadata = dict(getattr(signal, "metadata", {}) or {})
        return {
            "engine": getattr(signal, "module", "UNKNOWN"),
            "direction": getattr(signal, "direction", None),
            "entry": getattr(signal, "entry", None),
            "stop_loss": metadata.get("sl", metadata.get("stop_loss")),
            "target": metadata.get("target", metadata.get("tp1")),
        }
