"""Built-in job and agent scheduling policies."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime, timezone
from math import sqrt
from typing import Mapping

from agentswarm.core.agent import Agent
from agentswarm.core.job import Job


@dataclass(frozen=True, slots=True)
class AgentPerformance:
    attempts: int = 0
    successes: int = 0
    average_latency_seconds: float = 0.0

    @property
    def success_rate(self) -> float:
        return (self.successes + 1) / (self.attempts + 2)


class BaseScheduler(ABC):
    """Pluggable policy for queue ordering and agent selection."""

    def queue_key(self, job: Job, sequence: int) -> tuple[int, int]:
        """Return a stable priority-queue key for a job."""
        return (0, sequence)

    def queue_key_at(
        self, job: Job, sequence: int, enqueued_at: float, now: float
    ) -> tuple[int, int]:
        """Return a possibly time-dependent queue key; override for aging."""
        del enqueued_at, now
        return self.queue_key(job, sequence)

    @property
    def needs_queue_refresh(self) -> bool:
        return False

    @abstractmethod
    def select_agent(
        self,
        job: Job,
        available_agents: tuple[Agent, ...],
        active_by_agent: Mapping[str, int],
    ) -> Agent:
        """Choose one eligible agent with remaining execution capacity."""
        raise NotImplementedError

    def select_agent_with_metrics(
        self,
        job: Job,
        available_agents: tuple[Agent, ...],
        active_by_agent: Mapping[str, int],
        performance: Mapping[str, AgentPerformance],
    ) -> Agent:
        del performance
        return self.select_agent(job, available_agents, active_by_agent)

    def explain_selection(
        self,
        job: Job,
        available_agents: tuple[Agent, ...],
        active_by_agent: Mapping[str, int],
        selected: Agent,
    ) -> str:
        """Explain a selection without exposing job payloads or credentials."""
        del job
        active = active_by_agent.get(selected.id, 0)
        return (
            f"{type(self).__name__} selected {selected.id} from "
            f"{len(available_agents)} eligible agents; {active}/"
            f"{selected.max_concurrency} concurrency slots were occupied."
        )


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


class DeadlineScheduler(FIFOScheduler):
    """Dispatch jobs by earliest deadline, then preserve submission order."""

    def queue_key(self, job: Job, sequence: int) -> tuple[int, int]:
        if job.deadline is None:
            return (2**63 - 1, sequence)
        return (int(job.deadline.timestamp() * 1_000_000), sequence)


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


class PerformanceScheduler(FIFOScheduler):
    """Prefer agents with stronger observed reliability and lower latency."""

    def select_agent_with_metrics(
        self,
        job: Job,
        available_agents: tuple[Agent, ...],
        active_by_agent: Mapping[str, int],
        performance: Mapping[str, AgentPerformance],
    ) -> Agent:
        del job
        latencies = [
            performance[agent.id].average_latency_seconds
            for agent in available_agents
            if performance.get(agent.id, AgentPerformance()).attempts
        ]
        baseline_latency = sum(latencies) / len(latencies) if latencies else 1.0
        unexplored = tuple(
            agent
            for agent in available_agents
            if performance.get(agent.id, AgentPerformance()).attempts == 0
        )
        if unexplored:
            return min(
                unexplored,
                key=lambda agent: (
                    active_by_agent.get(agent.id, 0),
                    agent.id,
                ),
            )

        def score(agent: Agent) -> tuple[float, float, int, str]:
            stats = performance.get(agent.id, AgentPerformance())
            confidence = stats.attempts / (stats.attempts + 5)
            latency = (
                stats.average_latency_seconds * confidence
                + baseline_latency * (1 - confidence)
            )
            return (
                -stats.success_rate,
                latency,
                active_by_agent.get(agent.id, 0),
                agent.id,
            )

        return min(available_agents, key=score)


class AdaptiveScheduler(BaseScheduler):
    """Balance deadline urgency, aging, load, price, reliability, and weight."""

    def __init__(self, *, priority_aging_seconds: float = 15.0) -> None:
        if priority_aging_seconds <= 0:
            raise ValueError("priority_aging_seconds must be greater than 0")
        self.priority_aging_seconds = priority_aging_seconds

    @property
    def needs_queue_refresh(self) -> bool:
        return True

    def queue_key(self, job: Job, sequence: int) -> tuple[int, int]:
        now = datetime.now(timezone.utc).timestamp()
        return self.queue_key_at(job, sequence, now, now)

    def queue_key_at(
        self, job: Job, sequence: int, enqueued_at: float, now: float
    ) -> tuple[int, int]:
        waited = max(0.0, now - enqueued_at)
        aging_boost = int(waited / self.priority_aging_seconds)
        deadline_boost = 0
        if job.deadline is not None:
            seconds_until_deadline = (
                job.deadline - datetime.now(timezone.utc)
            ).total_seconds()
            deadline_boost = max(0, min(100, int((60 - seconds_until_deadline) / 2)))
        effective_priority = job.priority + aging_boost + deadline_boost
        return (-effective_priority, sequence)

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
                active_by_agent.get(agent.id, 0) / agent.max_concurrency,
                agent.id,
            ),
        )

    def select_agent_with_metrics(
        self,
        job: Job,
        available_agents: tuple[Agent, ...],
        active_by_agent: Mapping[str, int],
        performance: Mapping[str, AgentPerformance],
    ) -> Agent:
        del job
        costs = [
            agent.cost_per_1k_tokens
            for agent in available_agents
            if agent.cost_per_1k_tokens is not None
        ]
        latencies = [
            stats.average_latency_seconds
            for agent in available_agents
            if (stats := performance.get(agent.id)) is not None and stats.attempts
        ]
        max_cost = max(costs, default=1.0) or 1.0
        max_latency = max(latencies, default=1.0) or 1.0

        def score(agent: Agent) -> tuple[float, str]:
            stats = performance.get(agent.id, AgentPerformance())
            latency = (
                stats.average_latency_seconds / max_latency
                if stats.attempts
                else 0.5
            )
            cost = (
                agent.cost_per_1k_tokens / max_cost
                if agent.cost_per_1k_tokens is not None
                else 1.0
            )
            load = active_by_agent.get(agent.id, 0) / agent.max_concurrency
            reliability = 1 - stats.success_rate
            combined = 0.35 * load + 0.25 * cost + 0.25 * reliability + 0.15 * latency
            exploration_bonus = 0.2 / sqrt(stats.attempts + 1)
            return ((combined - exploration_bonus) / sqrt(agent.weight), agent.id)

        return min(available_agents, key=score)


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
    "deadline": DeadlineScheduler,
    "round_robin": RoundRobinScheduler,
    "weighted_round_robin": WeightedRoundRobinScheduler,
    "least_loaded": LeastLoadedScheduler,
    "least_cost": LeastCostScheduler,
    "performance": PerformanceScheduler,
    "adaptive": AdaptiveScheduler,
    "capability": CapabilityMatchingScheduler,
}


def create_scheduler(
    name: str, *, priority_aging_seconds: float = 15.0
) -> BaseScheduler:
    """Create a built-in scheduler by its configuration name."""
    try:
        scheduler_type = _SCHEDULERS[name.strip().lower()]
    except KeyError:
        choices = ", ".join(sorted(_SCHEDULERS))
        raise ValueError(f"unknown scheduler {name!r}; choose from: {choices}") from None
    if scheduler_type is AdaptiveScheduler:
        return AdaptiveScheduler(priority_aging_seconds=priority_aging_seconds)
    return scheduler_type()
