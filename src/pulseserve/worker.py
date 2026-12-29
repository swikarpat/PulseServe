from __future__ import annotations

import asyncio
import time

import httpx

from pulseserve.cache import build_cache_key, build_cache_store, SemanticCacheStore
from pulseserve.circuit_breaker import CircuitBreaker
from pulseserve.config import Settings
from pulseserve.router import choose_route
from pulseserve.schemas import (
    RawInboundEvent,
    ScoredRiskEvent,
    is_sla_met,
    parse_model_output_or_fallback,
)
from pulseserve.telemetry import PulseServeTelemetry
from pulseserve.vllm_client import (
    MockVLLMBackend,
    VLLMClientProtocol,
    VLLMHTTPError,
    VLLMStreamingClient,
)


class PulseServeWorker:
    """Async inference worker with bounded semaphore backpressure and strict output gating."""

    def __init__(
        self,
        settings: Settings,
        client: VLLMClientProtocol | None = None,
        cache: SemanticCacheStore | None = None,
        telemetry: PulseServeTelemetry | None = None,
    ) -> None:
        self.settings = settings
        self.semaphore = asyncio.Semaphore(settings.max_concurrency)
        self.breaker = CircuitBreaker(
            fail_threshold=settings.circuit_fail_threshold,
            reset_seconds=settings.circuit_reset_seconds,
        )
        self.telemetry = telemetry or PulseServeTelemetry()
        self.cache = cache or build_cache_store(
            backend=settings.cache_backend,
            redis_url=settings.redis_url,
            ttl_seconds=settings.cache_ttl_seconds,
        )
        self.client: VLLMClientProtocol = client or (
            MockVLLMBackend()
            if settings.mock_vllm
            else VLLMStreamingClient(
                base_url=settings.vllm_base_url,
                timeout_seconds=settings.vllm_timeout_seconds,
            )
        )
        self.inflight = 0

    def _build_fallback_event(
        self,
        event: RawInboundEvent,
        model_version: str,
        queue_wait_ms: float,
        ttft_ms: float,
        category: str,
    ) -> ScoredRiskEvent:
        self.telemetry.schema_fallback_total.inc()
        sla_ok = is_sla_met(queue_wait_ms, ttft_ms, event.deadline_ms)
        self.telemetry.sla_total.labels(event.sla_tier, "met" if sla_ok else "missed").inc()
        self.telemetry.requests_total.labels("FALLBACK", event.sla_tier, "FLAG_FOR_REVIEW").inc()
        return ScoredRiskEvent(
            event_id=event.event_id,
            trace_id=event.trace_id,
            author_id=event.author_id,
            post_id=event.post_id,
            model_tier="FALLBACK",
            model_version=model_version,
            risk_score=0.5,
            confidence=0.0,
            categories=[category],
            recommended_action="FLAG_FOR_REVIEW",
            sla_tier=event.sla_tier,
            ttft_ms=round(ttft_ms, 3),
            queue_wait_ms=round(queue_wait_ms, 3),
            schema_fallback_used=True,
        )

    async def score_event(self, event: RawInboundEvent) -> ScoredRiskEvent:
        route = choose_route(event, self.settings, inflight=self.inflight)
        cache_key = build_cache_key(event.tokenized_text, route.model_version)

        cached = self.cache.get(cache_key)
        if cached is not None:
            self.telemetry.cache_hits_total.inc()
            self.telemetry.queue_wait_ms.observe(0.0)
            self.telemetry.ttft_ms.observe(0.0)
            self.telemetry.sla_total.labels(event.sla_tier, "met").inc()
            self.telemetry.requests_total.labels("CACHE", event.sla_tier, cached["recommended_action"]).inc()
            return ScoredRiskEvent(
                event_id=event.event_id,
                trace_id=event.trace_id,
                author_id=event.author_id,
                post_id=event.post_id,
                model_tier="CACHE",
                model_version=route.model_version,
                risk_score=cached["risk_score"],
                confidence=cached["confidence"],
                categories=cached["categories"],
                recommended_action=cached["recommended_action"],
                sla_tier=event.sla_tier,
                ttft_ms=0.0,
                queue_wait_ms=0.0,
                schema_fallback_used=False,
            )

        if self.breaker.is_open():
            self.telemetry.circuit_open.set(1)
            self.telemetry.errors_total.labels("circuit_open").inc()
            return self._build_fallback_event(event, route.model_version, 0.0, 0.0, "circuit_open")

        t_wait_start = time.monotonic()
        await self.semaphore.acquire()
        queue_wait_ms = (time.monotonic() - t_wait_start) * 1000.0
        self.telemetry.queue_wait_ms.observe(queue_wait_ms)
        self.inflight += 1
        self.telemetry.inflight_requests.set(self.inflight)

        try:
            completion = await self.client.stream_score(event, route.model_version)
            self.breaker.record_success()
            self.telemetry.circuit_open.set(0)
        except (VLLMHTTPError, httpx.HTTPStatusError) as exc:
            self.breaker.record_failure()
            self.telemetry.circuit_open.set(1 if self.breaker.is_open() else 0)
            self.telemetry.errors_total.labels("http_error").inc()
            _ = exc
            return self._build_fallback_event(event, route.model_version, queue_wait_ms, 0.0, "vllm_http_error")
        except (TimeoutError, asyncio.TimeoutError, httpx.TimeoutException):
            self.breaker.record_failure()
            self.telemetry.circuit_open.set(1 if self.breaker.is_open() else 0)
            self.telemetry.errors_total.labels("timeout").inc()
            return self._build_fallback_event(event, route.model_version, queue_wait_ms, 0.0, "vllm_timeout")
        except Exception:
            self.breaker.record_failure()
            self.telemetry.circuit_open.set(1 if self.breaker.is_open() else 0)
            self.telemetry.errors_total.labels("unexpected").inc()
            raise
        finally:
            self.inflight -= 1
            self.telemetry.inflight_requests.set(self.inflight)
            self.semaphore.release()

        self.telemetry.ttft_ms.observe(completion.ttft_ms)
        model_out, fallback_used = parse_model_output_or_fallback(completion.raw_text)
        sla_ok = is_sla_met(queue_wait_ms, completion.ttft_ms, event.deadline_ms)
        self.telemetry.sla_total.labels(event.sla_tier, "met" if sla_ok else "missed").inc()

        if fallback_used:
            self.telemetry.schema_fallback_total.inc()
            tier = "FALLBACK"
        else:
            tier = route.model_tier
            self.cache.set(cache_key, model_out.model_dump())

        self.telemetry.requests_total.labels(tier, event.sla_tier, model_out.recommended_action).inc()

        return ScoredRiskEvent(
            event_id=event.event_id,
            trace_id=event.trace_id,
            author_id=event.author_id,
            post_id=event.post_id,
            model_tier=tier,
            model_version=route.model_version,
            risk_score=model_out.risk_score,
            confidence=model_out.confidence,
            categories=model_out.categories,
            recommended_action=model_out.recommended_action,
            sla_tier=event.sla_tier,
            ttft_ms=round(completion.ttft_ms, 3),
            queue_wait_ms=round(queue_wait_ms, 3),
            schema_fallback_used=fallback_used,
        )
