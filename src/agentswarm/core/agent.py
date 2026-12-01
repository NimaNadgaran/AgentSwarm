"""Execution resource model."""

from dataclasses import dataclass, field
from typing import Any, Mapping
from uuid import uuid4


@dataclass(slots=True)
class Agent:
    """A configured execution resource available to the scheduler."""

    provider: str
    model: str | None = None
    id: str = field(default_factory=lambda: str(uuid4()))
    name: str | None = None
    capabilities: frozenset[str] = field(default_factory=frozenset)
    max_concurrency: int = 1
    requests_per_minute: int | None = None
    tokens_per_minute: int | None = None
    cost_per_1k_tokens: float | None = None
    cost_limit: float | None = None
    enabled: bool = True
    config: Mapping[str, Any] = field(default_factory=dict)
    credentials: Mapping[str, str] = field(default_factory=dict, repr=False)
    weight: int = 1

    def __post_init__(self) -> None:
        if not self.provider.strip():
            raise ValueError("provider must not be empty")
        if not self.id.strip():
            raise ValueError("id must not be empty")
        if self.max_concurrency < 1:
            raise ValueError("max_concurrency must be at least 1")
        if self.weight < 1:
            raise ValueError("weight must be at least 1")
        if self.requests_per_minute is not None and self.requests_per_minute < 1:
            raise ValueError("requests_per_minute must be at least 1")
        if self.tokens_per_minute is not None and self.tokens_per_minute < 1:
            raise ValueError("tokens_per_minute must be at least 1")
        if self.cost_per_1k_tokens is not None and self.cost_per_1k_tokens < 0:
            raise ValueError("cost_per_1k_tokens must not be negative")
        if self.cost_limit is not None and self.cost_limit < 0:
            raise ValueError("cost_limit must not be negative")
        self.capabilities = frozenset(self.capabilities)
