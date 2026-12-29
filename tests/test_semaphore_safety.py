import asyncio

from pulseserve.config import Settings
from pulseserve.schemas import RawInboundEvent
from pulseserve.vllm_client import CompletionResult, VLLMHTTPError
from pulseserve.worker import PulseServeWorker


def _settings(max_concurrency: int = 2, fail_threshold: int = 10) -> Settings:
    return Settings(
        mock_vllm=True,
        vllm_base_url="http://unused:8001",
        slm_model="qwen-3b-int4-v1",
        llm_model="qwen-14b-awq-v1",
        vllm_timeout_seconds=0.5,
        max_concurrency=max_concurrency,
        circuit_fail_threshold=fail_threshold,
        circuit_reset_seconds=15.0,
        broker_enabled=False,
        kafka_bootstrap_servers="localhost:9092",
        cache_backend="memory",
        redis_url="redis://localhost:6379/0",
        cache_ttl_seconds=60,
    )


def _event(idx: int) -> RawInboundEvent:
    return RawInboundEvent(
        event_id=f"evt-{idx}",
        trace_id=f"trc-{idx}",
        source_platform="web",
        event_type="comment",
        author_id="usr-1",
        post_id="pst-1",
        tokenized_text=f"Unique message number {idx}",
        pii_token_ids=[],
        sla_tier="STANDARD",
        deadline_ms=250,
        ingested_at="2026-12-29T10:00:00Z",
    )


def test_semaphore_never_leaks_on_http_500():
    class Failing500Client:
        async def stream_score(self, event, model_version):
            await asyncio.sleep(0.01)
            raise VLLMHTTPError(500, "gpu boom")

    worker = PulseServeWorker(_settings(max_concurrency=2), client=Failing500Client())
    results = asyncio.run(_run_batch(worker, 6))

    assert all(r.model_tier == "FALLBACK" for r in results)
    assert all(r.recommended_action == "FLAG_FOR_REVIEW" for r in results)
    assert worker.inflight == 0
    assert worker.semaphore._value == 2


def test_semaphore_never_leaks_on_timeout():
    class TimeoutClient:
        async def stream_score(self, event, model_version):
            await asyncio.sleep(0.01)
            raise asyncio.TimeoutError()

    worker = PulseServeWorker(_settings(max_concurrency=2), client=TimeoutClient())
    results = asyncio.run(_run_batch(worker, 6))

    assert all(r.categories == ["vllm_timeout"] for r in results)
    assert worker.inflight == 0
    assert worker.semaphore._value == 2


def test_circuit_breaker_opens_after_repeated_failures():
    calls = 0

    class AlwaysFailClient:
        async def stream_score(self, event, model_version):
            nonlocal calls
            calls += 1
            raise VLLMHTTPError(503, "overloaded")

    worker = PulseServeWorker(_settings(max_concurrency=2, fail_threshold=2), client=AlwaysFailClient())

    async def _run():
        r1 = await worker.score_event(_event(1))
        r2 = await worker.score_event(_event(2))
        r3 = await worker.score_event(_event(3))
        return r1, r2, r3

    r1, r2, r3 = asyncio.run(_run())
    assert r1.categories == ["vllm_http_error"]
    assert r2.categories == ["vllm_http_error"]
    assert r3.categories == ["circuit_open"]
    assert calls == 2
    assert worker.inflight == 0
    assert worker.semaphore._value == 2


async def _run_batch(worker: PulseServeWorker, n: int):
    return await asyncio.gather(*(worker.score_event(_event(i)) for i in range(n)))


def test_streaming_client_parses_sse_and_measures_ttft():
    import httpx
    from pulseserve.vllm_client import VLLMStreamingClient

    def handler(request: httpx.Request) -> httpx.Response:
        sse = (
            'data: {"choices":[{"delta":{"content":"{\\"risk_score\\":0.2,"}}]}\n\n'
            'data: {"choices":[{"delta":{"content":"\\"confidence\\":0.9,\\"categories\\":[],\\"recommended_action\\":\\"LOG_ONLY\\"}"}}]}\n\n'
            "data: [DONE]\n\n"
        )
        return httpx.Response(200, text=sse, headers={"content-type": "text/event-stream"})

    client = VLLMStreamingClient("http://mock-vllm:8001", transport=httpx.MockTransport(handler))
    res: CompletionResult = asyncio.run(client.stream_score(_event(99), "qwen-3b-int4-v1"))
    assert '"LOG_ONLY"' in res.raw_text
    assert res.ttft_ms >= 0.0
