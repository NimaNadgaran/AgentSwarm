"""Run a local workload and watch jobs/agents update in a live terminal."""

import asyncio
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from agentswarm import Agent, AgentRegistry, AgentSwarmConfig, ExecutionEngine, Job
from agentswarm.providers import BaseProvider, ProviderResult


class SimulatedProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        index = job.payload["index"]
        await asyncio.sleep(0.12 + (index % 4) * 0.06)
        if index % 11 == 0 and job.attempt_count == 1:
            raise RuntimeError("simulated transient provider error")
        return ProviderResult(
            output={"answer": "yes", "agent": agent.id},
            usage={"total_tokens": job.estimated_tokens or 0},
        )


async def main() -> None:
    registry = AgentRegistry()
    for index, price in enumerate((0.0004, 0.0007, 0.001), start=1):
        registry.register(
            Agent(
                provider="simulation",
                model=f"demo-{index}",
                id=f"demo-agent-{index}",
                max_concurrency=2,
                cost_per_1k_tokens=price,
                capabilities={"read"},
            )
        )

    engine = ExecutionEngine(
        registry,
        {"simulation": SimulatedProvider()},
        AgentSwarmConfig(
            max_concurrency=5,
            scheduler_strategy="adaptive",
            default_max_retries=2,
            retry_initial_delay_seconds=0.15,
            retry_max_delay_seconds=0.5,
            retry_jitter_ratio=0,
        ),
    )
    stop_dashboard = asyncio.Event()
    dashboard = asyncio.create_task(
        engine.watch_dashboard(refresh_interval=0.25, stop_event=stop_dashboard)
    )
    try:
        jobs = [
            Job(
                payload={"prompt": "Do you read?", "index": index},
                requirements={"read"},
                estimated_tokens=80 + index,
                priority=index % 3,
            )
            for index in range(1, 31)
        ]
        await engine.run(jobs)
    finally:
        stop_dashboard.set()
        await asyncio.gather(dashboard, return_exceptions=True)
    print("Demo finished. Run again to watch a fresh workload.")


if __name__ == "__main__":
    asyncio.run(main())
