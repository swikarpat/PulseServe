import json
from pathlib import Path

from pulseserve.schemas import RawInboundEvent, ScoredRiskEvent

CONTRACT_PATH = Path(__file__).resolve().parents[1] / "contracts" / "contracts-v1.json"


def test_raw_inbound_event_matches_contract_v1():
    contract = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
    sample = contract["sample_messages"]["social.events.raw"]
    spec = contract["topics"]["social.events.raw"]

    parsed = RawInboundEvent.model_validate(sample)
    dumped = parsed.model_dump()
    for field in spec["required_fields"]:
        assert field in dumped
    assert parsed.schema_version == contract["contract_version"]


def test_scored_risk_event_matches_contract_v1():
    contract = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
    sample = contract["sample_messages"]["social.risk.scored"]
    spec = contract["topics"]["social.risk.scored"]

    parsed = ScoredRiskEvent.model_validate(sample)
    dumped = parsed.model_dump()
    for field in spec["required_fields"]:
        assert field in dumped
    assert parsed.model_tier in spec["enums"]["model_tier"]
    assert parsed.recommended_action in spec["enums"]["recommended_action"]
