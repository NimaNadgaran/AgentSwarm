"""Per-agent capacity, rate, token, health, and cost management."""

import asyncio
from collections import defaultdict, deque
from dataclasses import dataclass
from itertools import count
from time import monotonic
from typing import Callable, Mapping

from agentswarm.core.agent import Agent
from agentswarm.core.job import Job
from agentswarm.core.states import JobState
from agentswarm.providers.base import ProviderResult


class ResourceLimitError(RuntimeError):
    """Raised when a job can never fit an agent's configured resource limits."""


@dataclass(slots=True)
class ResourceLease:
    agent: Agent
    job: Job
    reservation_id: int
    estimated_tokens: int
    estimated_cost: float
    started_at: float


@dataclass(frozen=True, slots=True)
class ResourceSnapshot:
    agent_id: str
    active_jobs: int
    max_concurrency: int
    requests_last_minute: int
    tokens_last_minute: int
    total_cost: float
    healthy: bool
    available: bool


class ResourceManager:
    """Reserve agent capacity and enforce configured API resource limits."""

    WINDOW_SECONDS = 60.0

    def __init__(self) -> None:
        self._condition = asyncio.Condition()
        self._active: dict[str, int] = defaultdict(int)
        self._capacity_overrides: dict[str, int] = {}
        self._availability: dict[str, bool] = {}
        self._health: dict[str, bool] = {}
        self._requests: dict[str, deque[float]] = defaultdict(deque)
        self._tokens: dict[str, deque[tuple[float, int, int]]] = defaultdict(deque)
        self._total_cost: dict[str, float] = defaultdict(float)
        self._reserved_cost: dict[str, float] = defaultdict(float)
        self._lease_ids = count()

    @property
    def active_counts(self) -> Mapping[str, int]:
        return dict(self._active)

    async def acquire(
        self,
        job: Job,
        candidates: tuple[Agent, ...],
        select_agent: Callable[[Job, tuple[Agent, ...], Mapping[str, int]], Agent],
    ) -> tuple[Agent, ResourceLease] | None:
        """Wait for a suitable slot and atomically reserve its resources."""
        async with self._condition:
            while job.state is JobState.QUEUED:
                now = monotonic()
                ready: list[Agent] = []
                permanent_rejections = 0
                next_window_delay: float | None = None

                for agent in candidates:
                    if not agent.enabled or self._availability.get(agent.id, True) is False:
                        continue
                    if self._health.get(agent.id, True) is False:
                        continue

                    estimate = job.estimated_tokens
                    if agent.tokens_per_minute is not None:
                        if (
                            estimate is None
                            or estimate <= 0
                            or estimate > agent.tokens_per_minute
                        ):
                            permanent_rejections += 1
                            continue
                    if agent.cost_limit is not None:
                        if agent.cost_per_1k_tokens is None or estimate is None:
                            permanent_rejections += 1
                            continue

                    estimated_cost = self._estimate_cost(agent, estimate or 0)
                    if agent.cost_limit is not None:
                        committed = self._total_cost[agent.id] + estimated_cost
                        if committed > agent.cost_limit:
                            permanent_rejections += 1
                            continue
                        if committed + self._reserved_cost[agent.id] > agent.cost_limit:
                            continue

                    if self._active[agent.id] >= self._capacity(agent):
                        continue

                    self._prune(agent.id, now)
                    requests = self._requests[agent.id]
                    if (
                        agent.requests_per_minute is not None
                        and len(requests) >= agent.requests_per_minute
                    ):
                        delay = max(0.0, requests[0] + self.WINDOW_SECONDS - now)
                        next_window_delay = self._minimum_delay(next_window_delay, delay)
                        continue

                    if agent.tokens_per_minute is not None:
                        token_events = self._tokens[agent.id]
                        token_total = sum(tokens for _, _, tokens in token_events)
                        if token_total + (estimate or 0) > agent.tokens_per_minute:
                            delay = self._token_window_delay(
                                token_events,
                                token_total,
                                estimate or 0,
                                agent.tokens_per_minute,
                                now,
                            )
                            next_window_delay = self._minimum_delay(
                                next_window_delay, delay
                            )
                            continue
                    ready.append(agent)

                if ready:
                    active = dict(self._active)
                    agent = select_agent(job, tuple(ready), active)
                    if agent not in ready:
                        raise ValueError("scheduler selected an unavailable agent")
                    reservation_id = next(self._lease_ids)
                    estimate = job.estimated_tokens or 0
                    estimated_cost = self._estimate_cost(agent, estimate)
                    self._active[agent.id] += 1
                    self._requests[agent.id].append(now)
                    self._tokens[agent.id].append((now, reservation_id, estimate))
                    self._reserved_cost[agent.id] += estimated_cost
                    return agent, ResourceLease(
                        agent=agent,
                        job=job,
                        reservation_id=reservation_id,
                        estimated_tokens=estimate,
                        estimated_cost=estimated_cost,
                        started_at=now,
                    )

                if permanent_rejections == len(candidates) and candidates:
                    raise ResourceLimitError(
                        f"job {job.id} cannot fit any eligible agent's token or cost limits"
                    )
                if next_window_delay is None:
                    await self._condition.wait()
                else:
                    try:
                        await asyncio.wait_for(
                            self._condition.wait(), timeout=max(next_window_delay, 0.001)
                        )
                    except asyncio.TimeoutError:
                        pass
            return None

    async def release(
        self,
        lease: ResourceLease,
        result: ProviderResult | None = None,
        *,
        account_usage: bool = True,
    ) -> None:
        """Release a slot and reconcile reserved token and cost usage."""
        agent = lease.agent
        now = monotonic()
        actual_tokens = self._result_tokens(result, lease.estimated_tokens) if account_usage else 0
        actual_cost = self._estimate_cost(agent, actual_tokens) if account_usage else 0.0
        async with self._condition:
            self._active[agent.id] = max(0, self._active[agent.id] - 1)
            events = self._tokens[agent.id]
            for index, (timestamp, reservation_id, _) in enumerate(events):
                if reservation_id == lease.reservation_id:
                    if account_usage:
                        events[index] = (timestamp, reservation_id, actual_tokens)
                    else:
                        del events[index]
                    break
            if not account_usage:
                try:
                    self._requests[agent.id].remove(lease.started_at)
                except ValueError:
                    pass
            self._reserved_cost[agent.id] = max(
                0.0, self._reserved_cost[agent.id] - lease.estimated_cost
            )
            self._total_cost[agent.id] += actual_cost
            lease.job.cost += actual_cost
            self._prune(agent.id, now)
            self._condition.notify_all()

    async def set_capacity(self, agent_id: str, capacity: int) -> None:
        """Set a live concurrency override for an agent."""
        if capacity < 1:
            raise ValueError("capacity must be at least 1")
        async with self._condition:
            self._capacity_overrides[agent_id] = capacity
            self._condition.notify_all()

    async def set_available(self, agent_id: str, available: bool) -> None:
        """Enable or pause scheduling for an agent without removing it."""
        async with self._condition:
            self._availability[agent_id] = available
            self._condition.notify_all()

    async def set_health(self, agent_id: str, healthy: bool) -> None:
        """Update the most recent provider health-check result."""
        async with self._condition:
            self._health[agent_id] = healthy
            self._condition.notify_all()

    async def notify_waiters(self) -> None:
        """Wake jobs waiting for capacity or availability changes."""
        async with self._condition:
            self._condition.notify_all()

    def snapshot(self, agent: Agent) -> ResourceSnapshot:
        now = monotonic()
        self._prune(agent.id, now)
        return ResourceSnapshot(
            agent_id=agent.id,
            active_jobs=self._active[agent.id],
            max_concurrency=self._capacity(agent),
            requests_last_minute=len(self._requests[agent.id]),
            tokens_last_minute=sum(
                tokens for _, _, tokens in self._tokens[agent.id]
            ),
            total_cost=self._total_cost[agent.id],
            healthy=self._health.get(agent.id, True),
            available=agent.enabled and self._availability.get(agent.id, True),
        )

    def _capacity(self, agent: Agent) -> int:
        return self._capacity_overrides.get(agent.id, agent.max_concurrency)

    @staticmethod
    def _estimate_cost(agent: Agent, tokens: int) -> float:
        if agent.cost_per_1k_tokens is None:
            return 0.0
        return tokens * agent.cost_per_1k_tokens / 1000

    @staticmethod
    def _minimum_delay(current: float | None, new: float) -> float:
        return new if current is None else min(current, new)

    def _prune(self, agent_id: str, now: float) -> None:
        cutoff = now - self.WINDOW_SECONDS
        requests = self._requests[agent_id]
        while requests and requests[0] <= cutoff:
            requests.popleft()
        tokens = self._tokens[agent_id]
        while tokens and tokens[0][0] <= cutoff:
            tokens.popleft()

    def _token_window_delay(
        self,
        events: deque[tuple[float, int, int]],
        current_total: int,
        reservation: int,
        limit: int,
        now: float,
    ) -> float:
        for timestamp, _, tokens in events:
            current_total -= tokens
            if current_total + reservation <= limit:
                return max(0.0, timestamp + self.WINDOW_SECONDS - now)
        return self.WINDOW_SECONDS

    @staticmethod
    def _result_tokens(result: ProviderResult | None, fallback: int) -> int:
        if result is None:
            return fallback
        usage = result.usage
        total = usage.get("total_tokens")
        if total is not None:
            return max(0, int(total))
        input_tokens = int(usage.get("input_tokens", 0))
        output_tokens = int(usage.get("output_tokens", 0))
        if input_tokens or output_tokens:
            return max(0, input_tokens + output_tokens)
        return fallback
