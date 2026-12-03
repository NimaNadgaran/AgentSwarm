"""Persistent queue demo recovering an expired lease after a simulated worker crash."""

import asyncio
from uuid import uuid4

from agentswarm import Agent, AgentRegistry, AgentSwarmConfig, ExecutionEngine, Job, SQLiteJobStore
from agentswarm.core.states import JobState
from agentswarm.providers import BaseProvider, ProviderResult

from examples.use_cases.support import demo_data_dir, demo_sleep, report


class RecoveryProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        await demo_sleep(3)
        return ProviderResult(
            output={"recovered_payload": job.payload},
            usage={"input_tokens": 100, "output_tokens": 30, "total_tokens": 130},
        )


async def main() -> None:
    run_id = uuid4().hex[:10]
    store = SQLiteJobStore(
        demo_data_dir() / f"restart-recovery-{run_id}.sqlite3"
    )
    interrupted = Job(
        id=f"interrupted-{run_id}",
        payload={"task": "resume after lease expiry"},
        max_retries=2,
        estimated_tokens=130,
    )
    interrupted.transition_to(JobState.QUEUED)
    store.put(interrupted)
    claimed = store.claim("crashed-worker", 0.5, "fifo")
    if claimed is None:
        raise RuntimeError("could not prepare the simulated crashed-worker lease")
    running, lease = claimed
    running.transition_to(JobState.RUNNING)
    if not store.save(running, "crashed-worker", lease):
        raise RuntimeError("could not persist the simulated in-flight job")

    registry = AgentRegistry()
    registry.register(
        Agent(
            provider="recovery-demo",
            id="recovery-agent",
            name="recovery-worker",
            capabilities={"resume"},
            max_concurrency=2,
        )
    )
    engine = ExecutionEngine(
        registry,
        {"recovery-demo": RecoveryProvider()},
        AgentSwarmConfig(
            max_concurrency=2,
            scheduler_strategy="fifo",
            worker_lease_seconds=0.5,
            worker_poll_interval_seconds=0.02,
            default_max_retries=2,
        ),
        job_store=SQLiteJobStore(store.path),
        worker_id=f"restarted-worker-{run_id}",
    )
    jobs = [
        Job(
            payload={"record": f"REC-{index:04d}"},
            requirements={"resume"},
            estimated_tokens=130,
        )
        for index in range(39)
    ]
    print(f"Use case 4/5: SQLite queue {store.path}; wait for the crashed lease to expire.")
    await asyncio.sleep(0.55)
    await engine.start()
    dashboard = asyncio.create_task(
        engine.watch_dashboard(refresh_interval=0.5)
    )
    try:
        for job in jobs:
            await engine.submit(job)
        await engine.join()
        while True:
            recovered = await asyncio.to_thread(store.get, interrupted.id)
            if recovered is not None and recovered.state.is_terminal:
                break
            await asyncio.sleep(0.05)
    finally:
        dashboard.cancel()
        await asyncio.gather(dashboard, return_exceptions=True)
        await engine.shutdown()
    recovered = store.get(interrupted.id)
    persisted_jobs = [store.get(job.id) for job in jobs]
    report((job for job in persisted_jobs if job is not None), engine)
    print(
        f"Recovered job {recovered.id}: state={recovered.state.value}, "
        f"attempts={recovered.attempt_count}, stored at {store.path}"
    )


if __name__ == "__main__":
    asyncio.run(main())
