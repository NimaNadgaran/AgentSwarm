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
        )
