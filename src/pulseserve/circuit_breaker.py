from __future__ import annotations

import time


class CircuitBreaker:
    """Simple Closed -> Open -> Half-Open circuit breaker for GPU pod protection."""

    def __init__(self, fail_threshold: int = 5, reset_seconds: float = 15.0) -> None:
        self._fail_threshold = fail_threshold
        self._reset_seconds = reset_seconds
        self._consecutive_failures = 0
        self._opened_at: float | None = None

    def is_open(self, now: float | None = None) -> bool:
        if self._opened_at is None:
            return False
        ts = time.monotonic() if now is None else now
        if (ts - self._opened_at) >= self._reset_seconds:
            # Allow one half-open probe
            return False
        return True

    def record_success(self) -> None:
        self._consecutive_failures = 0
        self._opened_at = None

    def record_failure(self, now: float | None = None) -> None:
        ts = time.monotonic() if now is None else now
        self._consecutive_failures += 1
        if self._consecutive_failures >= self._fail_threshold:
            self._opened_at = ts

    @property
    def state_label(self) -> str:
        return "open" if self.is_open() else "closed"
