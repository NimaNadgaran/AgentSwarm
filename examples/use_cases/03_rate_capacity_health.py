"""Rate-limited surge with health checks, live capacity, and availability controls."""

import asyncio

from agentswarm import Agent, AgentRegistry, AgentSwarmConfig, ExecutionEngine, Job
from agentswarm.providers import BaseProvider, ProviderResult

from examples.use_cases.support import delay_scale, demo_sleep, report


class RegionalProvider(BaseProvider):
    def __init__(self) -> None:
        self.unhealthy = {"region-east"}

    async def health_check(self, agent: Agent) -> bool:
        return agent.id not in self.unhealthy

    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        await demo_sleep(0.2)
        return ProviderResult(
            output={"request": job.payload["request"], "region": agent.name},
            usage={"input_tokens": 180, "output_tokens": 20, "total_tokens": 200},
        )


async def main() -> None:
    registry = AgentRegistry()
    for agent_id, region in (
        ("region-east", "east"),
        ("region-central", "central"),
        ("region-west", "west"),
    ):
        registry.register(
            Agent(
                provider="regional-api",
                id=agent_id,
                name=region,
                capabilities={"lookup"},
                max_concurrency=2,
                requests_per_minute=40 if delay_scale() >= 0.01 else 10_000,
                tokens_per_minute=100_000,
                cost_per_1k_tokens=0.001,
                cost_limit=1.0,
            )
        )
    provider = RegionalProvider()
    engine = ExecutionEngine(
        registry,
        {"regional-api": provider},
        AgentSwarmConfig(
            max_concurrency=6,
            scheduler_strategy="priority",
            default_max_retries=1,
            health_check_interval_seconds=60,
        ),
    )
    jobs = [
        Job(
            payload={"request": f"lookup-{index:04d}"},
            requirements={"lookup"},
            priority=-100 if index == 124 else 10,
            estimated_tokens=200,
            max_retries=1,
        )
        for index in range(125)
    ]

    async def adjust_resources() -> None:
        await demo_sleep(2)
        await engine.set_agent_capacity("region-central", 1)
        await engine.set_agent_available("region-west", False)
        print("\nControl plane: central capacity -> 1; west paused.")
        await demo_sleep(3)
        provider.unhealthy.discard("region-east")
        await engine.refresh_health()
        await engine.set_agent_available("region-west", True)
        await engine.set_agent_capacity("region-central", 2)
        print("\nControl plane: east health restored; west resumed; central capacity -> 2.")

    print(
        "Use case 3/5: 125 requests; health recovery, 40 RPM caps, "
        "capacity changes, and queued-job cancellation."
    )
    await engine.start()
    stop_dashboard = asyncio.Event()
    dashboard = asyncio.create_task(
        engine.watch_dashboard(refresh_interval=0.5, stop_event=stop_dashboard)
    )
    control_task = None
    try:
        for agent in registry.list():
            await engine.set_agent_available(agent.id, False)
        for job in jobs:
            await engine.submit(job)
        if not await engine.cancel_job(jobs[-1].id):
            raise RuntimeError("could not cancel the deliberately low-priority queued job")
        print(f"\nControl plane: cancelled queued job {jobs[-1].id}.")
        for agent in registry.list():
            await engine.set_agent_available(agent.id, True)
        control_task = asyncio.create_task(adjust_resources())
        await engine.join()
        await control_task
    finally:
        if control_task is not None and not control_task.done():
            control_task.cancel()
            await asyncio.gather(control_task, return_exceptions=True)
        stop_dashboard.set()
        await asyncio.gather(dashboard, return_exceptions=True)
        await engine.shutdown()
    report(jobs, engine)
    if jobs[-1].state.value != "cancelled":
        raise RuntimeError("the queued cancellation example did not cancel its target")
    for agent in registry.list():
        snapshot = engine.resource_snapshot(agent.id)
        print(
            f"{agent.name}: requests in current window={snapshot.requests_last_minute}; "
            f"healthy={snapshot.healthy}; available={snapshot.available}; "
            f"effective concurrency={snapshot.max_concurrency}"
        )


if __name__ == "__main__":
    asyncio.run(main())
