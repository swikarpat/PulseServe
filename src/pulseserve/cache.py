from __future__ import annotations

import hashlib
import json
import logging
import re
import time
from collections import OrderedDict
from typing import Protocol

logger = logging.getLogger(__name__)


class SemanticCacheStore(Protocol):
    def get(self, key: str) -> dict | None: ...
    def set(self, key: str, value: dict) -> None: ...


def build_cache_key(text: str, model_version: str) -> str:
    normalized = re.sub(r"\s+", " ", text.lower()).strip()
    digest = hashlib.sha256(f"{model_version}:{normalized}".encode("utf-8")).hexdigest()
    return f"pulseserve:sem:{digest}"


class InMemorySemanticCache:
    """Bounded TTL cache avoiding duplicate GPU calls for identical spam payloads."""

    def __init__(self, ttl_seconds: int = 300, max_entries: int = 20000) -> None:
        self._ttl_seconds = ttl_seconds
        self._max_entries = max_entries
        self._store: OrderedDict[str, tuple[float, dict]] = OrderedDict()

    def get(self, key: str, now: float | None = None) -> dict | None:
        ts = time.monotonic() if now is None else now
        item = self._store.get(key)
        if item is None:
            return None
        expires_at, val = item
        if expires_at <= ts:
            self._store.pop(key, None)
            return None
        self._store.move_to_end(key)
        return dict(val)

    def set(self, key: str, value: dict, now: float | None = None) -> None:
        ts = time.monotonic() if now is None else now
        while len(self._store) >= self._max_entries:
            self._store.popitem(last=False)
        self._store[key] = (ts + self._ttl_seconds, dict(value))
        self._store.move_to_end(key)


class RedisSemanticCache:
    def __init__(self, redis_url: str, ttl_seconds: int = 300, max_entries: int = 20000, client=None) -> None:
        self._ttl_seconds = ttl_seconds
        self._fallback = InMemorySemanticCache(ttl_seconds=ttl_seconds, max_entries=max_entries)
        if client is not None:
            self._client = client
        else:
            import redis

            self._client = redis.Redis.from_url(
                redis_url,
                socket_connect_timeout=0.5,
                socket_timeout=0.5,
                decode_responses=True,
            )

    def get(self, key: str) -> dict | None:
        try:
            raw = self._client.get(key)
            return json.loads(raw) if raw else None
        except Exception as exc:
            logger.warning("Redis cache GET failed (%s); using in-memory cache.", exc)
            return self._fallback.get(key)

    def set(self, key: str, value: dict) -> None:
        try:
            self._client.set(key, json.dumps(value), ex=self._ttl_seconds)
        except Exception as exc:
            logger.warning("Redis cache SET failed (%s); using in-memory cache.", exc)
            self._fallback.set(key, value)


def build_cache_store(backend: str, redis_url: str, ttl_seconds: int) -> SemanticCacheStore:
    if backend == "redis":
        try:
            return RedisSemanticCache(redis_url=redis_url, ttl_seconds=ttl_seconds)
        except Exception as exc:
            logger.warning("Failed to init Redis cache (%s); using in-memory cache.", exc)
    return InMemorySemanticCache(ttl_seconds=ttl_seconds)
