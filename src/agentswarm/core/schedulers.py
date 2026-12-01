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


class WeightedRoundRobinScheduler(BaseScheduler):
    """Rotate across agents while assigning more turns to higher weights."""

    def __init__(self) -> None:
        self._current_weights: dict[str, int] = {}

    def select_agent(
        self,
        job: Job,
        available_agents: tuple[Agent, ...],
        active_by_agent: Mapping[str, int],
    ) -> Agent:
        del job, active_by_agent
        ordered = tuple(sorted(available_agents, key=lambda agent: agent.id))
        available_ids = {agent.id for agent in ordered}
        self._current_weights = {
            agent_id: weight
            for agent_id, weight in self._current_weights.items()
            if agent_id in available_ids
        }
        total_weight = 0
        selected: Agent | None = None
        for agent in ordered:
            self._current_weights[agent.id] = (
                self._current_weights.get(agent.id, 0) + agent.weight
            )
            total_weight += agent.weight
            if (
                selected is None
                or self._current_weights[agent.id]
                > self._current_weights[selected.id]
            ):
                selected = agent
        if selected is None:
            raise ValueError("no available agents")
        self._current_weights[selected.id] -= total_weight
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


class LeastCostScheduler(FIFOScheduler):
    """Prefer the lowest configured token price, then the least-loaded agent."""

    def select_agent(
        self,
        job: Job,
        available_agents: tuple[Agent, ...],
        active_by_agent: Mapping[str, int],
    ) -> Agent:
        del job
        return min(
            available_agents,
            key=lambda agent: (
                agent.cost_per_1k_tokens is None,
                agent.cost_per_1k_tokens
                if agent.cost_per_1k_tokens is not None
                else float("inf"),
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
    "weighted_round_robin": WeightedRoundRobinScheduler,
    "least_loaded": LeastLoadedScheduler,
    "least_cost": LeastCostScheduler,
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
