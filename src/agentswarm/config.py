"""Framework configuration with optional environment overrides."""

import os
from dataclasses import dataclass, field
from typing import Any, Mapping


@dataclass(frozen=True, slots=True)
class AgentSwarmConfig:
    max_concurrency: int = 16
    default_max_retries: int = 2
    scheduler_strategy: str = "fifo"
    health_check_interval_seconds: float = 30.0
    provider_options: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    scheduler_refresh_interval_seconds: float = 1.0
    priority_aging_interval_seconds: float = 15.0
    retry_initial_delay_seconds: float = 0.25
    retry_multiplier: float = 2.0
    retry_max_delay_seconds: float = 30.0
    retry_jitter_ratio: float = 0.1
    circuit_breaker_failure_threshold: int = 5
    circuit_breaker_reset_seconds: float = 30.0
    worker_lease_seconds: float = 60.0
    worker_poll_interval_seconds: float = 0.1

    def __post_init__(self) -> None:
        if self.max_concurrency < 1:
            raise ValueError("max_concurrency must be at least 1")
        if self.default_max_retries < 0:
            raise ValueError("default_max_retries must not be negative")
        if not self.scheduler_strategy.strip():
            raise ValueError("scheduler_strategy must not be empty")
        if self.health_check_interval_seconds <= 0:
            raise ValueError("health_check_interval_seconds must be greater than 0")
        if self.scheduler_refresh_interval_seconds <= 0:
            raise ValueError("scheduler_refresh_interval_seconds must be greater than 0")
        if self.priority_aging_interval_seconds <= 0:
            raise ValueError("priority_aging_interval_seconds must be greater than 0")
        if self.retry_initial_delay_seconds < 0 or self.retry_max_delay_seconds < 0:
            raise ValueError("retry delays must not be negative")
        if self.retry_multiplier < 1 or not 0 <= self.retry_jitter_ratio <= 1:
            raise ValueError("invalid retry multiplier or jitter ratio")
        if self.circuit_breaker_failure_threshold < 1 or self.circuit_breaker_reset_seconds <= 0:
            raise ValueError("invalid circuit breaker settings")
        if self.worker_lease_seconds <= 0 or self.worker_poll_interval_seconds <= 0:
            raise ValueError("worker lease and poll intervals must be greater than 0")

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "AgentSwarmConfig":
        values = os.environ if environ is None else environ
        return cls(
            max_concurrency=int(values.get("AGENTSWARM_MAX_CONCURRENCY", "16")),
            default_max_retries=int(values.get("AGENTSWARM_DEFAULT_MAX_RETRIES", "2")),
            scheduler_strategy=values.get("AGENTSWARM_SCHEDULER_STRATEGY", "fifo"),
            health_check_interval_seconds=float(
                values.get("AGENTSWARM_HEALTH_CHECK_INTERVAL_SECONDS", "30")
            ),
            scheduler_refresh_interval_seconds=float(
                values.get("AGENTSWARM_SCHEDULER_REFRESH_INTERVAL_SECONDS", "1")
            ),
            priority_aging_interval_seconds=float(
                values.get("AGENTSWARM_PRIORITY_AGING_INTERVAL_SECONDS", "15")
            ),
            retry_initial_delay_seconds=float(values.get("AGENTSWARM_RETRY_INITIAL_DELAY_SECONDS", "0.25")),
            retry_multiplier=float(values.get("AGENTSWARM_RETRY_MULTIPLIER", "2")),
            retry_max_delay_seconds=float(values.get("AGENTSWARM_RETRY_MAX_DELAY_SECONDS", "30")),
            retry_jitter_ratio=float(values.get("AGENTSWARM_RETRY_JITTER_RATIO", "0.1")),
            circuit_breaker_failure_threshold=int(values.get("AGENTSWARM_CIRCUIT_BREAKER_FAILURE_THRESHOLD", "5")),
            circuit_breaker_reset_seconds=float(values.get("AGENTSWARM_CIRCUIT_BREAKER_RESET_SECONDS", "30")),
            worker_lease_seconds=float(values.get("AGENTSWARM_WORKER_LEASE_SECONDS", "60")),
            worker_poll_interval_seconds=float(values.get("AGENTSWARM_WORKER_POLL_INTERVAL_SECONDS", "0.1")),
        )
