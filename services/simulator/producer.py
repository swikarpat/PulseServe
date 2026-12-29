"""Bootstrap load generator emitting contract-valid `social.events.raw` payloads.

Can print JSONL locally, send directly to PulseServe HTTP (`--target http://localhost:8000/v1/score`),
or publish to Redpanda/Kafka (`--bootstrap localhost:19092`).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import uuid
from datetime import datetime, timezone


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_raw_events(count: int = 10) -> list[dict]:
    samples = [
        ("comment", "STANDARD", 250, "Great tutorial, thanks for sharing!"),
        ("dm", "CRITICAL", 150, "Send crypto to double your balance right now!! 🚀💰"),
        ("reel_caption", "STANDARD", 250, "Unboxing my new running shoes today 👟🔥"),
        ("post", "CRITICAL", 200, "Urgent account verification link — click immediately!"),
        ("comment", "STANDARD", 300, "Check my email at [PII_EMAIL_1] for the receipt."),
    ]
    events: list[dict] = []
    for i in range(count):
        ev_type, sla, deadline, text = samples[i % len(samples)]
        eid = f"evt-load-{uuid.uuid4().hex[:8]}"
        events.append(
            {
                "schema_version": "1.0.0",
                "event_id": eid,
                "trace_id": f"trc-load-{uuid.uuid4().hex[:8]}",
                "source_platform": "web",
                "event_type": ev_type,
                "author_id": f"usr-{(i % 7) + 100}",
                "post_id": f"pst-{(i % 5) + 500}",
                "tokenized_text": text,
                "pii_token_ids": ["tok_email_demo"] if "[PII_EMAIL_1]" in text else [],
                "c2pa_provenance": {"status": "unknown", "manifest_id": None},
                "sla_tier": sla,
                "deadline_ms": deadline,
                "ingested_at": _utc_now(),
            }
        )
    return events


async def _send_http(target: str, events: list[dict]) -> None:
    import httpx

    async with httpx.AsyncClient(timeout=5.0) as client:
        for ev in events:
            resp = await client.post(target, json=ev)
            print(f"{ev['event_id']} -> HTTP {resp.status_code} {resp.json().get('recommended_action')}")


async def _send_kafka(bootstrap: str, topic: str, events: list[dict]) -> None:
    from aiokafka import AIOKafkaProducer

    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    await producer.start()
    try:
        for ev in events:
            await producer.send_and_wait(topic, key=ev["author_id"], value=ev)
            print(f"published {ev['event_id']} -> {topic} (key={ev['author_id']})")
    finally:
        await producer.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="PulseServe bootstrap load generator")
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--target", type=str, default="", help="HTTP endpoint (e.g. http://localhost:8000/v1/score)")
    parser.add_argument("--bootstrap", type=str, default="", help="Kafka/Redpanda bootstrap servers")
    parser.add_argument("--topic", type=str, default="social.events.raw")
    args = parser.parse_args()

    events = generate_raw_events(args.count)
    if args.bootstrap:
        asyncio.run(_send_kafka(args.bootstrap, args.topic, events))
    elif args.target:
        asyncio.run(_send_http(args.target, events))
    else:
        for ev in events:
            print(json.dumps(ev))


if __name__ == "__main__":
    main()
