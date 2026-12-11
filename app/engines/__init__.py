"""Composable signal-engine framework.

Momentum Explosion and Hybrid CALL/PUT are independent registered engines.
"""
from .manager import EngineManager
from .momentum_explosion import MomentumExplosionEngine
from .hybrid_call_put import HybridCallPutEngine
from .reserved import ReservedEngine

__all__ = ["EngineManager", "MomentumExplosionEngine", "HybridCallPutEngine", "ReservedEngine"]
