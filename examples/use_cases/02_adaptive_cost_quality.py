"""Adaptive batch balancing agent cost, latency, deadlines, and priority aging."""

import asyncio
from collections import Counter
from datetime import datetime, timedelta, timezone

from agentswarm import Agent, AgentRegistry, AgentSwarmConfig, ExecutionEngine, Job
from agentswarm.providers import BaseProvider, ProviderResult

from examples.use_cases.support import demo_sleep, report, run_with_dashboard


class QualityProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        latency = float(agent.config["latency"])
        await demo_sleep(latency)
        return ProviderResult(
            output={"record": job.payload["record"], "reviewed_by": agent.name},
            usage={"input_tokens": 150, "output_tokens": 45, "total_tokens": 195},
        )


async def main() -> None:
    registry = AgentRegistry()
    configs = (
        ("quality-premium", "accurate-slow", 0.004, 4.0, 3),
        ("quality-balanced", "balanced", 0.0012, 3.2, 2),
        ("quality-economy", "economy-fast", 0.0003, 2.4, 1),
    )
    for agent_id, name, price, latency, weight in configs:
        registry.register(
            Agent(
                provider="simulated-review",
                id=agent_id,
                name=name,
                capabilities={"review"},
                max_concurrency=2,
                cost_per_1k_tokens=price,
                cost_limit=2.0,
                weight=weight,
                config={"latency": latency},
            )
        )
    engine = ExecutionEngine(
        registry,
        {"simulated-review": QualityProvider()},
        AgentSwarmConfig(
            max_concurrency=6,
            scheduler_strategy="adaptive",
            priority_aging_interval_seconds=5,
            scheduler_refresh_interval_seconds=0.25,
            default_max_retries=1,
        ),
    )
    now = datetime.now(timezone.utc)
    jobs = [
        Job(
            payload={"record": f"DOC-{index:04d}", "text": "Short review sample."},
            requirements={"review"},
            priority=index % 4,
            deadline=now + timedelta(seconds=90 + (index % 12) * 15),
            estimated_tokens=195,
        )
        for index in range(150)
    ]
    print("Use case 2/5: 150 reviews; adaptive dispatch weighs price, speed, weight, and urgency.")
    await run_with_dashboard(engine, jobs)
    report(jobs, engine)
    counts = Counter(job.assigned_agent_id for job in jobs)
    print(f"Agent distribution: {dict(counts)}")
    for agent in registry.list():
        usage = engine.resource_snapshot(agent.id)
        print(f"{agent.name}: cost=${usage.total_cost:.6f}; requests={usage.requests_last_minute}")


if __name__ == "__main__":
    asyncio.run(main())
