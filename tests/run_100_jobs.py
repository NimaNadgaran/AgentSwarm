"""Manual resource-management run: 100 short jobs over five agents."""

import asyncio
import logging
import os
import sys
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from agentswarm import Agent, AgentRegistry, AgentSwarmConfig, ExecutionEngine, Job
from agentswarm.providers import BaseProvider, ProviderResult


LOG_PATH = Path(__file__).with_name("run.log")


class LocalTestProvider(BaseProvider):
    def __init__(self) -> None:
        self._active: Counter[str] = Counter()
        self.peak_concurrency: Counter[str] = Counter()

    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        self._active[agent.id] += 1
        self.peak_concurrency[agent.id] = max(
            self.peak_concurrency[agent.id], self._active[agent.id]
        )
        try:
            await asyncio.sleep(0.01)
            return ProviderResult(
                output=f"Yes, I read: {job.payload}",
                usage={"input_tokens": 3, "output_tokens": 3, "total_tokens": 6},
            )
        finally:
            self._active[agent.id] -= 1


def configure_logging() -> logging.Logger:
    logger = logging.getLogger("agentswarm.manual_run")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    for handler in (
        logging.FileHandler(LOG_PATH, mode="w", encoding="utf-8"),
        logging.StreamHandler(),
    ):
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    return logger


async def main() -> None:
    logger = configure_logging()
    registry = AgentRegistry()
    agents: list[Agent] = []
    for index in range(5):
        number = index + 1
        agent = Agent(
            provider="local-test",
            model=os.getenv(f"AGENTSWARM_AGENT_{number}_MODEL", "local-echo"),
            name=f"test-agent-{number}",
            max_concurrency=2,
            requests_per_minute=100,
            tokens_per_minute=180,
            cost_per_1k_tokens=0.002,
            cost_limit=0.01,
            config={
                "api_base_url": os.getenv(
                    f"AGENTSWARM_AGENT_{number}_BASE_URL", ""
                )
            },
            credentials={
                "api_key": os.getenv(f"AGENTSWARM_AGENT_{number}_API_KEY", "")
            },
        )
        registry.register(agent)
        agents.append(agent)

    provider = LocalTestProvider()
    engine = ExecutionEngine(
        registry,
        {"local-test": provider},
        AgentSwarmConfig(max_concurrency=10, scheduler_strategy="round_robin"),
    )
    jobs = [Job(payload="Did you read this?", estimated_tokens=6) for _ in range(100)]
    logger.info("Starting 100 jobs across five agents using the local test provider")
    completed = await engine.run(jobs)

    by_agent = Counter(job.assigned_agent_id for job in completed)
    succeeded = sum(job.state.value == "succeeded" for job in completed)
    for job in completed:
        logger.info(
            "job=%s state=%s agent=%s attempts=%d cost=%.8f result=%r",
            job.id,
            job.state.value,
            job.assigned_agent_id,
            job.attempt_count,
            job.cost,
            job.result.output if isinstance(job.result, ProviderResult) else None,
        )

    logger.info("Completed %d/100 jobs across %d agents", succeeded, len(by_agent))
    for agent in agents:
        snapshot = engine.resource_snapshot(agent.id)
        logger.info(
            "agent=%s jobs=%d peak_concurrency=%d limit=%d requests_last_minute=%d "
            "tokens_last_minute=%d total_cost=%.8f healthy=%s available=%s",
            agent.name,
            by_agent[agent.id],
            provider.peak_concurrency[agent.id],
            snapshot.max_concurrency,
            snapshot.requests_last_minute,
            snapshot.tokens_last_minute,
            snapshot.total_cost,
            snapshot.healthy,
            snapshot.available,
        )

    invalid = [job for job in completed if job.state.value != "succeeded"]
    overloaded = [
        agent
        for agent in agents
        if provider.peak_concurrency[agent.id] > agent.max_concurrency
    ]
    if invalid or len(by_agent) != 5 or overloaded:
        logger.error(
            "Run failed: failed_jobs=%d, agents_used=%d, overloaded_agents=%d",
            len(invalid),
            len(by_agent),
            len(overloaded),
        )
        raise RuntimeError("manual resource-management run did not meet expectations")
    logger.info("Run passed: all jobs succeeded and agent limits were respected")


if __name__ == "__main__":
    asyncio.run(main())
