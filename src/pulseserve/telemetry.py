from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest


class PulseServeTelemetry:
    """Per-instance Prometheus telemetry registry (safe across parallel unit tests)."""

    def __init__(self) -> None:
        self.registry = CollectorRegistry()

        self.requests_total = Counter(
            "pulseserve_requests_total",
            "Total scored requests",
            ["model_tier", "sla_tier", "action"],
            registry=self.registry,
        )
        self.queue_wait_ms = Histogram(
            "pulseserve_queue_wait_ms",
            "Time spent waiting to acquire the bounded semaphore (ms)",
            buckets=(1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500),
            registry=self.registry,
        )
        self.ttft_ms = Histogram(
            "pulseserve_ttft_ms",
            "Time to first token from vLLM streaming call (ms)",
            buckets=(5, 15, 30, 50, 100, 200, 350, 500, 1000, 2500),
            registry=self.registry,
        )
        self.sla_total = Counter(
            "pulseserve_sla_total",
            "SLA compliance count",
            ["sla_tier", "status"],
            registry=self.registry,
        )
        self.schema_fallback_total = Counter(
            "pulseserve_schema_fallback_total",
            "Malformed/truncated model outputs downgraded to FLAG_FOR_REVIEW",
            registry=self.registry,
        )
        self.cache_hits_total = Counter(
            "pulseserve_cache_hits_total",
            "Semantic cache hits",
            registry=self.registry,
        )
        self.errors_total = Counter(
            "pulseserve_vllm_errors_total",
            "vLLM HTTP/timeout/circuit errors",
            ["kind"],
            registry=self.registry,
        )
        self.inflight_requests = Gauge(
            "pulseserve_inflight_requests",
            "Current in-flight streaming requests holding semaphore permits",
            registry=self.registry,
        )
        self.circuit_open = Gauge(
            "pulseserve_circuit_open",
            "1 when vLLM circuit breaker is open, else 0",
            registry=self.registry,
        )

    def render_prometheus(self) -> bytes:
        return generate_latest(self.registry)
