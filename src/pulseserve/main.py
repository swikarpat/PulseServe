from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response
from prometheus_client import CONTENT_TYPE_LATEST

from pulseserve.config import Settings, load_settings
from pulseserve.schemas import RawInboundEvent, ScoredRiskEvent
from pulseserve.worker import PulseServeWorker

logger = logging.getLogger(__name__)


async def _kafka_loop(settings: Settings, worker: PulseServeWorker, stop_event: asyncio.Event) -> None:
    from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

    consumer = AIOKafkaConsumer(
        settings.topic_raw,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.consumer_group,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
        enable_auto_commit=True,
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )
    await consumer.start()
    await producer.start()
    try:
        while not stop_event.is_set():
            batches = await consumer.getmany(timeout_ms=250, max_records=32)
            for _tp, msgs in batches.items():
                for msg in msgs:
                    try:
                        inbound = RawInboundEvent.model_validate(msg.value)
                        scored = await worker.score_event(inbound)
                        await producer.send_and_wait(
                            settings.topic_scored,
                            key=scored.author_id,
                            value=scored.model_dump(),
                        )
                    except Exception as exc:
                        logger.warning("Skipping invalid raw event: %s", exc)
    finally:
        await consumer.stop()
        await producer.stop()


def create_app(worker: PulseServeWorker | None = None, settings: Settings | None = None) -> FastAPI:
    cfg = settings or load_settings()
    active_worker = worker or PulseServeWorker(cfg)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        stop_event = asyncio.Event()
        bg_task = None
        if cfg.broker_enabled:
            bg_task = asyncio.create_task(_kafka_loop(cfg, active_worker, stop_event))
        yield
        if bg_task is not None:
            stop_event.set()
            bg_task.cancel()
            try:
                await bg_task
            except asyncio.CancelledError:
                pass

    app = FastAPI(title="PulseServe", version="1.0.0", lifespan=lifespan)
    app.state.worker = active_worker

    @app.get("/healthz")
    async def healthz() -> dict:
        return {
            "status": "ok",
            "service": "pulseserve",
            "mock_vllm": cfg.mock_vllm,
            "inflight": active_worker.inflight,
            "circuit_state": active_worker.breaker.state_label,
        }

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(
            content=active_worker.telemetry.render_prometheus(),
            media_type=CONTENT_TYPE_LATEST,
        )

    @app.post("/v1/score", response_model=ScoredRiskEvent)
    async def score(event: RawInboundEvent) -> ScoredRiskEvent:
        return await active_worker.score_event(event)

    return app


app = create_app()
