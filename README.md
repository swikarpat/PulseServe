# PulseServe (Team B — Primary) — Core AI Inference, SLA Routing & Telemetry

Core inference worker for the **Social AI Trust & Safety** ecosystem (`eventshield` → **`pulseserve`** → `ledgerguard`).
Consumes clean, PII-tokenized events from `social.events.raw`, enforces bounded `asyncio.Semaphore` backpressure, routes by SLA tier, streams from an OpenAI-compatible `vLLM` endpoint (or CPU `MOCK_VLLM=true` stub), validates output strictly with Pydantic, and publishes recommendations to `social.risk.scored` (**never direct bans**).

## Architecture

```text
[ social.events.raw ] (key=author_id)
          |
          v
[ PulseServe Worker :8000 ]
  • Semantic Cache (prompt_hash + model_v; Redis or in-memory TTL)
  • SLA-Aware Router (CRITICAL -> LLM_14B, STANDARD -> SLM_3B; downgrades if busy)
  • Bounded asyncio.Semaphore (always released in try/finally)
  • Circuit Breaker (opens on repeated vLLM errors/timeouts)
  • Streaming /v1/chat/completions Client (queue_wait_ms + ttft_ms)
  • Strict Pydantic Output Gate (malformed/truncated -> FLAG_FOR_REVIEW)
          |                                   |
          v (SSE streaming)                   v (Contract v1.0.0)
[ vLLM GPU Engine :8001 ]           [ social.risk.scored ]
   (or MOCK_VLLM=true)                (Team C: LedgerGuard)

Observability (Prometheus :9090 scrapes):
  • pulseserve:8000/metrics  (queue_wait_ms, ttft_ms, sla_met, schema_fallback, inflight)
  • vllm:8001/metrics        (scheduler queue, KV-cache usage)
  • dcgm-exporter:9400/metrics (GPU VRAM & SM utilization, optional --profile gpu)
```

## Failure Modes & Mitigations

| Failure Mode | Mitigation |
| :--- | :--- |
| Viral 10x spike | Kafka buffers on disk; `asyncio.Semaphore` bounds concurrent GPU streams and tracks `queue_wait_ms`. |
| HTTP 500 / timeout / cancelled stream | `try/finally` guarantees zero semaphore leaks; circuit breaker opens and emits `FALLBACK` (`FLAG_FOR_REVIEW`). |
| Truncated or emoji-corrupted JSON | Strict Pydantic output gate catches parse/validation failure and emits safe `FLAG_FOR_REVIEW` with `schema_fallback_used=true` and all required fields intact. |
| Repeated bot spam text | Semantic cache keyed by SHA-256 `(normalized_text, model_version)` skips redundant GPU calls. |

## Local Setup & Tests

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pytest -q
```

### Run Locally (CPU Stub Mode, No GPU Needed)

```bash
cp .env.example .env
MOCK_VLLM=true uvicorn pulseserve.main:app --reload --port 8000
PYTHONPATH=src python3 services/simulator/producer.py --count 10 --target http://localhost:8000/v1/score
```

### Docker Compose (Shared `social-ai-net`)

```bash
docker network create social-ai-net
docker compose --profile broker up -d --build
# Add `--profile gpu` on NVIDIA hosts to enable DCGM exporter on :9400.
```
