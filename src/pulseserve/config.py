from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    mock_vllm: bool
    vllm_base_url: str
    slm_model: str
    llm_model: str
    vllm_timeout_seconds: float
    max_concurrency: int
    circuit_fail_threshold: int
    circuit_reset_seconds: float
    broker_enabled: bool
    kafka_bootstrap_servers: str
    cache_backend: str
    redis_url: str
    cache_ttl_seconds: int
    topic_raw: str = "social.events.raw"
    topic_scored: str = "social.risk.scored"
    consumer_group: str = "pulseserve-workers"


def load_settings() -> Settings:
    return Settings(
        mock_vllm=os.getenv("MOCK_VLLM", "true").strip().lower() in {"1", "true", "yes"},
        vllm_base_url=os.getenv("VLLM_BASE_URL", "http://vllm:8001").rstrip("/"),
        slm_model=os.getenv("VLLM_SLM_MODEL", "qwen-3b-int4-v1").strip(),
        llm_model=os.getenv("VLLM_LLM_MODEL", "qwen-14b-awq-v1").strip(),
        vllm_timeout_seconds=float(os.getenv("VLLM_TIMEOUT_SECONDS", "2.0")),
        max_concurrency=int(os.getenv("PULSESERVE_MAX_CONCURRENCY", "8")),
        circuit_fail_threshold=int(os.getenv("PULSESERVE_CIRCUIT_FAIL_THRESHOLD", "5")),
        circuit_reset_seconds=float(os.getenv("PULSESERVE_CIRCUIT_RESET_SECONDS", "15")),
        broker_enabled=os.getenv("PULSESERVE_BROKER_ENABLED", "false").strip().lower() in {"1", "true", "yes"},
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092").strip(),
        cache_backend=os.getenv("PULSESERVE_CACHE_BACKEND", "memory").strip().lower(),
        redis_url=os.getenv("PULSESERVE_REDIS_URL", "redis://localhost:6379/0").strip(),
        cache_ttl_seconds=int(os.getenv("PULSESERVE_CACHE_TTL_SECONDS", "300")),
    )
