"""Unified asynchronous provider interface."""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Mapping

from agentswarm.core.agent import Agent
from agentswarm.core.job import Job


@dataclass(slots=True)
class ProviderResult:
    """Standardized output returned by provider implementations."""

    output: Any
    usage: Mapping[str, int | float] = field(default_factory=dict)
    metadata: Mapping[str, Any] = field(default_factory=dict)


class BaseProvider(ABC):
    """Adapter contract shared by hosted, local, and custom providers."""

    @abstractmethod
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        """Execute a job using the selected agent resource."""
        raise NotImplementedError

    async def health_check(self, agent: Agent) -> bool:
        """Return whether this provider can currently serve the agent."""
        return True
