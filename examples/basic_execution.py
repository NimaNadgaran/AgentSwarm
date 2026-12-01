"""Run 100 jobs across 30 agents with bounded concurrent execution."""

import asyncio
from collections import Counter

from agentswarm import (
    Agent,
    AgentRegistry,
    AgentSwarmConfig,
    ExecutionEngine,
    Job,
    ProviderResult,
)
from agentswarm.providers import BaseProvider


class DemoProvider(BaseProvider):
    def __init__(self) -> None:
        self.active_by_agent: Counter[str] = Counter()
        self.peak_by_agent: Counter[str] = Counter()

    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        self.active_by_agent[agent.id] += 1
        self.peak_by_agent[agent.id] = max(
            self.peak_by_agent[agent.id], self.active_by_agent[agent.id]
        )
        try:
            await asyncio.sleep(0.01)
            return ProviderResult(output={"job_id": job.id, "agent_id": agent.id})
        finally:
            self.active_by_agent[agent.id] -= 1


async def main() -> None:
    registry = AgentRegistry()
    agents = [
        Agent(provider="demo", name=f"agent-{index:02d}", max_concurrency=2)
        for index in range(30)
    ]
    for agent in agents:
        registry.register(agent)

    provider = DemoProvider()
    engine = ExecutionEngine(
        registry,
        {"demo": provider},
        AgentSwarmConfig(max_concurrency=60, scheduler_strategy="round_robin"),
    )
    jobs = [Job(payload={"index": index}) for index in range(100)]
    completed = await engine.run(jobs)

    counts = Counter(job.assigned_agent_id for job in completed)
    failed = [job for job in completed if job.state.value != "succeeded"]
    print(f"Completed {len(completed) - len(failed)}/{len(completed)} jobs")
    print(
        f"Used {len(counts)} agents; peak concurrency per agent: "
        f"{max(provider.peak_by_agent.values(), default=0)}"
    )
    if failed:
        raise RuntimeError(f"{len(failed)} jobs failed: {failed[0].error}")
    if len(counts) != 30 or any(
        provider.peak_by_agent[agent.id] > agent.max_concurrency for agent in agents
    ):
        raise RuntimeError("agent usage did not respect the configured limits")


if __name__ == "__main__":
    asyncio.run(main())
