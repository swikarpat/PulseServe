from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

CONTRACT_VERSION = "1.0.0"

EventType = Literal["post", "comment", "dm", "reel_caption", "profile_update"]
SLATier = Literal["CRITICAL", "STANDARD"]
C2PAStatus = Literal["verified_human", "synthetic_flagged", "unknown"]
ModelTier = Literal["SLM_3B", "LLM_14B", "CACHE", "FALLBACK"]
RecommendedAction = Literal["LOG_ONLY", "FLAG_FOR_REVIEW", "ESCALATE_TO_DESK"]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class C2PAProvenance(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: C2PAStatus = "unknown"
    manifest_id: str | None = None


class RawInboundEvent(BaseModel):
    """Consumed from `social.events.raw` (matches contracts-v1.json)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: str = CONTRACT_VERSION
    event_id: str
    trace_id: str
    source_platform: str
    event_type: EventType
    author_id: str
    post_id: str
    tokenized_text: str
    pii_token_ids: list[str]
    c2pa_provenance: C2PAProvenance = Field(default_factory=C2PAProvenance)
    sla_tier: SLATier
    deadline_ms: int = Field(ge=10, le=30000)
    ingested_at: str


class ModelRiskOutput(BaseModel):
    """Strict output gate for raw model JSON before publishing downstream."""

    model_config = ConfigDict(extra="forbid")

    risk_score: float = Field(ge=0.0, le=1.0)
    confidence: float = Field(ge=0.0, le=1.0)
    categories: list[str] = Field(default_factory=list)
    recommended_action: RecommendedAction


class ScoredRiskEvent(BaseModel):
    """Published to `social.risk.scored` (matches contracts-v1.json)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: str = CONTRACT_VERSION
    event_id: str
    trace_id: str
    author_id: str
    post_id: str
    model_tier: ModelTier
    model_version: str
    risk_score: float = Field(ge=0.0, le=1.0)
    confidence: float = Field(ge=0.0, le=1.0)
    categories: list[str]
    recommended_action: RecommendedAction
    sla_tier: SLATier
    ttft_ms: float = Field(ge=0.0)
    queue_wait_ms: float = Field(ge=0.0)
    schema_fallback_used: bool
    scored_at: str = Field(default_factory=utc_now_iso)


def is_sla_met(queue_wait_ms: float, ttft_ms: float, deadline_ms: int) -> bool:
    """Returns True when total wait + first-token latency fits inside `deadline_ms`."""
    return (queue_wait_ms + ttft_ms) <= float(deadline_ms)


def parse_model_output_or_fallback(raw_text: str) -> tuple[ModelRiskOutput, bool]:
    """Parses model output strictly; falls back safely to `FLAG_FOR_REVIEW` on any error.

    Handles accidental markdown fences around JSON and safely guards against
    truncated or emoji-heavy corrupted responses without dropping required fields.
    """
    cleaned = raw_text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned, flags=re.I)
        cleaned = re.sub(r"\s*```$", "", cleaned).strip()

    try:
        parsed_json = json.loads(cleaned)
        validated = ModelRiskOutput.model_validate(parsed_json)
        return validated, False
    except (json.JSONDecodeError, ValidationError, TypeError, ValueError):
        fallback = ModelRiskOutput(
            risk_score=0.5,
            confidence=0.0,
            categories=["schema_fallback"],
            recommended_action="FLAG_FOR_REVIEW",
        )
        return fallback, True
