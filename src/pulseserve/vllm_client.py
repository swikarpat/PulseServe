from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from typing import Protocol

import httpx

from pulseserve.schemas import RawInboundEvent


@dataclass(frozen=True)
class CompletionResult:
    raw_text: str
    ttft_ms: float


class VLLMClientProtocol(Protocol):
    async def stream_score(self, event: RawInboundEvent, model_version: str) -> CompletionResult: ...


class VLLMHTTPError(RuntimeError):
    def __init__(self, status_code: int, detail: str = "") -> None:
        super().__init__(f"vLLM HTTP {status_code}: {detail}")
        self.status_code = status_code


class VLLMStreamingClient:
    """OpenAI-compatible SSE streaming client for `/v1/chat/completions`."""

    def __init__(self, base_url: str, timeout_seconds: float = 2.0, transport=None) -> None:
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout_seconds
        self._transport = transport

    async def stream_score(self, event: RawInboundEvent, model_version: str) -> CompletionResult:
        payload = {
            "model": model_version,
            "stream": True,
            "temperature": 0.0,
            "max_tokens": 180,
            "messages": [
                {
                    "role": "system",
                    "content": (
                        "Return JSON only with keys: risk_score (0..1), confidence (0..1), "
                        "categories (list[str]), recommended_action (LOG_ONLY|FLAG_FOR_REVIEW|ESCALATE_TO_DESK)."
                    ),
                },
                {"role": "user", "content": event.tokenized_text},
            ],
        }
        t0 = time.monotonic()
        first_token_ms: float | None = None
        chunks: list[str] = []

        async with httpx.AsyncClient(timeout=self._timeout, transport=self._transport) as client:
            async with client.stream(
                "POST",
                f"{self._base_url}/v1/chat/completions",
                json=payload,
            ) as resp:
                if resp.status_code >= 400:
                    body = (await resp.aread()).decode("utf-8", errors="ignore")[:200]
                    raise VLLMHTTPError(resp.status_code, body)

                async for line in resp.aiter_lines():
                    s = line.strip()
                    if not s.startswith("data: "):
                        continue
                    data_str = s[6:].strip()
                    if not data_str or data_str == "[DONE]":
                        continue
                    obj = json.loads(data_str)
                    delta = obj.get("choices", [{}])[0].get("delta", {}).get("content", "")
                    if delta:
                        if first_token_ms is None:
                            first_token_ms = (time.monotonic() - t0) * 1000.0
                        chunks.append(delta)

        elapsed_ms = (time.monotonic() - t0) * 1000.0
        return CompletionResult(
            raw_text="".join(chunks),
            ttft_ms=first_token_ms if first_token_ms is not None else elapsed_ms,
        )


class MockVLLMBackend:
    """Deterministic CPU stub for local development and laptop testing (`MOCK_VLLM=true`)."""

    def __init__(self, latency_ms: float = 8.0) -> None:
        self._latency_ms = latency_ms

    async def stream_score(self, event: RawInboundEvent, model_version: str) -> CompletionResult:
        t0 = time.monotonic()
        await asyncio.sleep(self._latency_ms / 1000.0)
        ttft_ms = (time.monotonic() - t0) * 1000.0

        lower = event.tokenized_text.lower()
        if any(k in lower for k in ["crypto", "double your balance", "urgent account", "click immediately"]):
            out = {
                "risk_score": 0.91,
                "confidence": 0.94,
                "categories": ["scam_phishing"],
                "recommended_action": "ESCALATE_TO_DESK",
            }
        elif event.c2pa_provenance.status == "synthetic_flagged":
            out = {
                "risk_score": 0.45,
                "confidence": 0.80,
                "categories": ["synthetic_media"],
                "recommended_action": "FLAG_FOR_REVIEW",
            }
        else:
            out = {
                "risk_score": 0.12,
                "confidence": 0.95,
                "categories": [],
                "recommended_action": "LOG_ONLY",
            }
        return CompletionResult(raw_text=json.dumps(out), ttft_ms=ttft_ms)
