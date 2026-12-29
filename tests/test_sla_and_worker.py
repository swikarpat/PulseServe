import asyncio
import importlib.util
from pathlib import Path

from fastapi.testclient import TestClient

from pulseserve.config import Settings
from pulseserve.main import create_app
from pulseserve.schemas import RawInboundEvent, is_sla_met
from pulseserve.vllm_client import CompletionResult
from pulseserve.worker import PulseServeWorker


def _settings(max_concurrency: int = 1) -> Settings:
    return Settings(
        mock_vllm=True,
        vllm_base_url="http://unused:8001",
        slm_model="qwen-3b-int4-v1",
        llm_model="qwen-14b-awq-v1",
        vllm_timeout_seconds=1.0,
        max_concurrency=max_concurrency,
        circuit_fail_threshold=5,
        circuit_reset_seconds=15.0,
        broker_enabled=False,
        kafka_bootstrap_servers="localhost:9092",
        cache_backend="memory",
        redis_url="redis://localhost:6379/0",
        cache_ttl_seconds=60,
    )


def _event(eid: str, text: str, sla_tier: str = "STANDARD", deadline_ms: int = 250) -> RawInboundEvent:
    return RawInboundEvent(
        event_id=eid,
        trace_id=f"trc-{eid}",
        source_platform="web",
        event_type="comment",
        author_id="usr-7",
        post_id="pst-7",
        tokenized_text=text,
        pii_token_ids=[],
        sla_tier=sla_tier,  # type: ignore[arg-type]
        deadline_ms=deadline_ms,
        ingested_at="2026-12-29T10:00:00Z",
    )


def test_is_sla_met_boundary_math():
    assert is_sla_met(queue_wait_ms=10.0, ttft_ms=140.0, deadline_ms=150) is True
    assert is_sla_met(queue_wait_ms=10.1, ttft_ms=140.0, deadline_ms=150) is False


def test_queue_wait_ms_and_ttft_ms_measured_under_contention():
    class SlowClient:
        async def stream_score(self, event, model_version):
            await asyncio.sleep(0.05)
            return CompletionResult(
                raw_text='{"risk_score":0.1,"confidence":0.95,"categories":[],"recommended_action":"LOG_ONLY"}',
                ttft_ms=50.0,
            )

    worker = PulseServeWorker(_settings(max_concurrency=1), client=SlowClient())

    async def _run():
        return await asyncio.gather(
            worker.score_event(_event("a", "first unique message")),
            worker.score_event(_event("b", "second unique message")),
        )

    r1, r2 = asyncio.run(_run())
    waits = sorted([r1.queue_wait_ms, r2.queue_wait_ms])
    assert waits[0] < 20.0
    assert waits[1] >= 40.0  # waited behind the first request's 50ms slot
    assert r1.ttft_ms == 50.0
    assert r2.ttft_ms == 50.0


def test_sla_routing_and_semantic_cache_hit():
    worker = PulseServeWorker(_settings(max_concurrency=4))
    ev_crit = _event("c1", "Send crypto to double your balance right now!", sla_tier="CRITICAL", deadline_ms=150)
    r1 = asyncio.run(worker.score_event(ev_crit))
    assert r1.model_tier == "LLM_14B"
    assert r1.recommended_action == "ESCALATE_TO_DESK"

    # Identical text hits semantic cache without touching vLLM again
    ev_dup = _event("c2", "Send crypto to double your balance right now!", sla_tier="CRITICAL", deadline_ms=150)
    r2 = asyncio.run(worker.score_event(ev_dup))
    assert r2.model_tier == "CACHE"
    assert r2.queue_wait_ms == 0.0
    assert r2.ttft_ms == 0.0


def test_http_endpoints_and_simulator_producer():
    app = create_app(settings=_settings(max_concurrency=4))
    client = TestClient(app)

    assert client.get("/healthz").json()["mock_vllm"] is True

    spec = importlib.util.spec_from_file_location(
        "producer",
        Path(__file__).resolve().parents[1] / "services" / "simulator" / "producer.py",
    )
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    events = mod.generate_raw_events(3)
    assert len(events) == 3

    for ev in events:
        resp = client.post("/v1/score", json=ev)
        assert resp.status_code == 200
        assert resp.json()["schema_fallback_used"] is False

    metrics_text = client.get("/metrics").text
    assert "pulseserve_queue_wait_ms_bucket" in metrics_text
    assert "pulseserve_ttft_ms_bucket" in metrics_text
    assert "pulseserve_sla_total" in metrics_text
