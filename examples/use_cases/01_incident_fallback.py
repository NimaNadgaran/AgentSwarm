"""Incident triage batch with transient failures, retries, and circuit-breaker fallback."""

import asyncio
from collections import Counter
from datetime import datetime, timedelta, timezone

from agentswarm import Agent, AgentRegistry, AgentSwarmConfig, ExecutionEngine, Job
from agentswarm.providers import BaseProvider, ProviderResult

from examples.use_cases.support import demo_sleep, report, run_with_dashboard


class TriageProvider(BaseProvider):
    def __init__(self) -> None:
        self.agent_calls: Counter[str] = Counter()
        self.successes: Counter[str] = Counter()

    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        self.agent_calls[agent.id] += 1
        if agent.id == "a-triage-primary":
            await demo_sleep(0.05)
            raise TimeoutError("simulated primary-region timeout")
        await demo_sleep(3.2)
        self.successes[agent.id] += 1
        return ProviderResult(
            output={"ticket": job.payload["ticket"], "summary": "triaged"},
            usage={"input_tokens": 80, "output_tokens": 30, "total_tokens": 110},
        )


async def main() -> None:
    registry = AgentRegistry()
    for agent_id, name in (
        ("a-triage-primary", "primary-region"),
        ("b-triage-backup", "backup-region"),
    ):
        registry.register(
            Agent(
                provider="simulated-triage",
                id=agent_id,
                name=name,
                capabilities={"incident-triage"},
                max_concurrency=1 if agent_id == "a-triage-primary" else 4,
            )
        )
    provider = TriageProvider()
    engine = ExecutionEngine(
        registry,
        {"simulated-triage": provider},
        AgentSwarmConfig(
            max_concurrency=4,
            scheduler_strategy="priority",
            default_max_retries=1,
            retry_initial_delay_seconds=0.05,
            retry_max_delay_seconds=0.05,
            retry_jitter_ratio=0,
            circuit_breaker_failure_threshold=1,
            circuit_breaker_reset_seconds=10,
        ),
    )
    deadline_base = datetime.now(timezone.utc)
    jobs = [
        Job(
            payload={"ticket": f"INC-{index:04d}", "region": index % 4},
            requirements={"incident-triage"},
            priority=10 if index % 9 == 0 else 1,
            deadline=deadline_base + timedelta(minutes=2 + index % 5),
            estimated_tokens=110,
        )
        for index in range(80)
    ]
    print("Use case 1/5: 80 incidents; primary times out; retries fail over to backup.")
    await run_with_dashboard(engine, jobs)
    report(jobs, engine)
    print(f"Attempts by agent: {dict(provider.agent_calls)}")
    print(f"Successful calls by agent: {dict(provider.successes)}")
    failed_count = sum(job.state.value != "succeeded" for job in jobs)
    if failed_count:
        raise RuntimeError(f"incident triage left {failed_count} jobs unsuccessful")


if __name__ == "__main__":
    asyncio.run(main())
