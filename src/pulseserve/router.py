from __future__ import annotations

from dataclasses import dataclass

from pulseserve.config import Settings
from pulseserve.schemas import ModelTier, RawInboundEvent


@dataclass(frozen=True)
class RouteDecision:
    model_tier: ModelTier
    model_version: str


def choose_route(
    event: RawInboundEvent,
    settings: Settings,
    inflight: int,
) -> RouteDecision:
    """SLA-aware router:
    - CRITICAL events use the deeper 14B LLM unless GPU concurrency is near saturation (>75%),
      in which case load-shed gracefully to the fast 3B SLM to protect TTFT deadlines.
    - STANDARD events always take the low-cost quantized 3B SLM fast path.
    """
    high_pressure = inflight >= max(1, int(settings.max_concurrency * 0.75))
    if event.sla_tier == "CRITICAL" and not high_pressure:
        return RouteDecision(model_tier="LLM_14B", model_version=settings.llm_model)
    return RouteDecision(model_tier="SLM_3B", model_version=settings.slm_model)
