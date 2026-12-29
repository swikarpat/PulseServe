import pytest

from pulseserve.schemas import parse_model_output_or_fallback


@pytest.mark.parametrize(
    "raw",
    [
        '{"risk_score": 0.9, "confidence": 0.8, "categories": ["spam", "🚀🔥',  # truncated emoji-heavy JSON
        '{"risk_score": 1.8, "confidence": 0.5, "categories": [], "recommended_action": "LOG_ONLY"}',  # out of range
        '{"risk_score": 0.4, "confidence": 0.5, "categories": [], "recommended_action": "BAN_NOW"}',  # invalid action
        '{"risk_score": 0.4}',  # missing required fields
        "not json at all 🚨",  # pure garbage
    ],
)
def test_malformed_or_truncated_output_falls_back_safely(raw):
    out, fallback_used = parse_model_output_or_fallback(raw)
    assert fallback_used is True
    assert out.recommended_action == "FLAG_FOR_REVIEW"
    assert out.risk_score == 0.5
    assert out.confidence == 0.0
    assert out.categories == ["schema_fallback"]


def test_valid_fenced_json_passes_gate():
    raw = '```json\n{"risk_score": 0.88, "confidence": 0.93, "categories": ["scam"], "recommended_action": "ESCALATE_TO_DESK"}\n```'
    out, fallback_used = parse_model_output_or_fallback(raw)
    assert fallback_used is False
    assert out.risk_score == 0.88
    assert out.recommended_action == "ESCALATE_TO_DESK"
