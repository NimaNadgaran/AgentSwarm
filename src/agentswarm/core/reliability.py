"""Retry and circuit-breaker policies used by execution engines."""

from dataclasses import dataclass
import random
from threading import Lock
from time import monotonic


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Exponential retry delay with optional bounded jitter."""

    initial_delay_seconds: float = 0.25
    multiplier: float = 2.0
    max_delay_seconds: float = 30.0
    jitter_ratio: float = 0.1

    def __post_init__(self) -> None:
        if self.initial_delay_seconds < 0 or self.max_delay_seconds < 0:
            raise ValueError("retry delays must not be negative")
        if self.multiplier < 1:
            raise ValueError("retry multiplier must be at least 1")
        if not 0 <= self.jitter_ratio <= 1:
            raise ValueError("jitter_ratio must be between 0 and 1")

    def delay(self, attempt: int) -> float:
        if attempt < 1:
            raise ValueError("attempt must be at least 1")
        base = min(
            self.max_delay_seconds,
            self.initial_delay_seconds * self.multiplier ** (attempt - 1),
        )
        return max(0.0, base * random.uniform(1 - self.jitter_ratio, 1 + self.jitter_ratio))


class CircuitBreaker:
    """Small thread-safe breaker with one half-open probe at a time."""

    def __init__(self, failure_threshold: int = 5, reset_after_seconds: float = 30.0) -> None:
        if failure_threshold < 1 or reset_after_seconds <= 0:
            raise ValueError("invalid circuit breaker settings")
        self.failure_threshold = failure_threshold
        self.reset_after_seconds = reset_after_seconds
        self._failures = 0
        self._opened_at: float | None = None
        self._probe_active = False
        self._lock = Lock()

    def try_acquire(self) -> bool:
        with self._lock:
            if self._opened_at is None:
                return True
            if monotonic() - self._opened_at < self.reset_after_seconds or self._probe_active:
                return False
            self._probe_active = True
            return True

    def record_success(self) -> None:
        with self._lock:
            self._failures = 0
            self._opened_at = None
            self._probe_active = False

    def record_failure(self) -> None:
        with self._lock:
            self._probe_active = False
            self._failures += 1
            if self._failures >= self.failure_threshold:
                self._opened_at = monotonic()

    def release_probe(self) -> None:
        with self._lock:
            self._probe_active = False
