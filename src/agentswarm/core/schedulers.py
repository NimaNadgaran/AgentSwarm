"""Built-in job and agent scheduling policies."""

from abc import ABC, abstractmethod
from typing import Mapping

from agentswarm.core.agent import Agent
from agentswarm.core.job import Job


class BaseScheduler(ABC):
    """Pluggable policy for queue ordering and agent selection."""

    def queue_key(self, job: Job, sequence: int) -> tuple[int, int]:
        """Return a stable priority-queue key for a job."""
        return (0, sequence)

    @abstractmethod
    def select_agent(
        self,
        job: Job,
        available_agents: tuple[Agent, ...],
        active_by_agent: Mapping[str, int],
    ) -> Agent:
        """Choose one eligible agent with remaining execution capacity."""
        raise NotImplementedError


class FIFOScheduler(BaseScheduler):
    """Run jobs FIFO and choose agents in stable identifier order."""

    def select_agent(
        self,
        job: Job,
        available_agents: tuple[Agent, ...],
        active_by_agent: Mapping[str, int],
    ) -> Agent:
        return min(available_agents, key=lambda agent: agent.id)


class PriorityScheduler(FIFOScheduler):
    """Run higher-priority jobs first, preserving submission order for ties."""

    def queue_key(self, job: Job, sequence: int) -> tuple[int, int]:
        return (-job.priority, sequence)


class RoundRobinScheduler(BaseScheduler):
    """Run jobs FIFO and rotate agent selection across available agents."""

    def __init__(self) -> None:
        self._last_agent_id: str | None = None

    def select_agent(
        self,
        job: Job,
        available_agents: tuple[Agent, ...],
        active_by_agent: Mapping[str, int],
    ) -> Agent:
        ordered = tuple(sorted(available_agents, key=lambda agent: agent.id))
        if self._last_agent_id is None:
            selected = ordered[0]
        else:
            selected = next(
                (agent for agent in ordered if agent.id > self._last_agent_id),
                ordered[0],
            )
        self._last_agent_id = selected.id
        return selected


class LeastLoadedScheduler(FIFOScheduler):
    """Run jobs FIFO and choose the agent with the lowest capacity usage."""

    def select_agent(
        self,
        job: Job,
        available_agents: tuple[Agent, ...],
        active_by_agent: Mapping[str, int],
    ) -> Agent:
        return min(
            available_agents,
            key=lambda agent: (
                active_by_agent.get(agent.id, 0) / agent.max_concurrency,
                active_by_agent.get(agent.id, 0),
                agent.id,
            ),
        )


class CapabilityMatchingScheduler(FIFOScheduler):
    """Prefer agents whose capabilities most closely match each job."""

    def select_agent(
        self,
        job: Job,
        available_agents: tuple[Agent, ...],
        active_by_agent: Mapping[str, int],
    ) -> Agent:
        return min(
            available_agents,
            key=lambda agent: (
                len(agent.capabilities - job.requirements),
                active_by_agent.get(agent.id, 0) / agent.max_concurrency,
                active_by_agent.get(agent.id, 0),
                agent.id,
            ),
        )


_SCHEDULERS: dict[str, type[BaseScheduler]] = {
    "fifo": FIFOScheduler,
    "priority": PriorityScheduler,
    "round_robin": RoundRobinScheduler,
    "least_loaded": LeastLoadedScheduler,
    "capability": CapabilityMatchingScheduler,
}


def create_scheduler(name: str) -> BaseScheduler:
    """Create a built-in scheduler by its configuration name."""
    try:
        scheduler_type = _SCHEDULERS[name.strip().lower()]
    except KeyError:
        choices = ", ".join(sorted(_SCHEDULERS))
        raise ValueError(f"unknown scheduler {name!r}; choose from: {choices}") from None
    return scheduler_type()
