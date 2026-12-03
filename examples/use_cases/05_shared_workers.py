"""Two independent engines coordinate work through one durable SQLite queue."""

import asyncio
from collections import Counter
from pathlib import Path
from uuid import uuid4

from agentswarm import Agent, AgentRegistry, AgentSwarmConfig, ExecutionEngine, Job, SQLiteJobStore
from agentswarm.providers import BaseProvider, ProviderResult

from examples.use_cases.support import demo_data_dir, demo_sleep


class SharedProvider(BaseProvider):
    def __init__(self) -> None:
        self.claimed: Counter[str] = Counter()

    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        self.claimed[job.id] += 1
        await demo_sleep(3)
        return ProviderResult(
            output={"handled": job.payload["request"], "worker_safe": True},
            usage={"input_tokens": 90, "output_tokens": 25, "total_tokens": 115},
        )


def make_engine(store_path: Path, provider: SharedProvider, worker_name: str) -> ExecutionEngine:
    registry = AgentRegistry()
    registry.register(
        Agent(
            provider="shared-queue",
            id="shared-agent",
            name="shared-capacity",
            capabilities={"process"},
            max_concurrency=4,
        )
    )
    return ExecutionEngine(
        registry,
        {"shared-queue": provider},
        AgentSwarmConfig(
            max_concurrency=2,
            scheduler_strategy="priority",
            worker_lease_seconds=10,
            worker_poll_interval_seconds=0.02,
            default_max_retries=1,
        ),
        job_store=SQLiteJobStore(store_path),
        worker_id=worker_name,
    )


async def main() -> None:
    run_id = uuid4().hex[:10]
    store_path = demo_data_dir() / f"shared-workers-{run_id}.sqlite3"
    provider = SharedProvider()
    worker_a = make_engine(store_path, provider, f"worker-a-{run_id}")
    worker_b = make_engine(store_path, provider, f"worker-b-{run_id}")
    jobs = [
        Job(
            payload={"request": f"TASK-{index:04d}"},
            requirements={"process"},
            priority=index % 5,
            estimated_tokens=115,
            idempotency_key=f"{run_id}:task:{index}",
        )
        for index in range(80)
    ]
    print(f"Use case 5/5: two worker engines, 80 durable jobs, store={store_path}.")
    await asyncio.gather(worker_a.start(), worker_b.start())
    try:
        for job in jobs:
            await worker_a.submit(job)
        duplicate = await worker_b.submit(
            Job(
                payload={"request": "must not execute twice"},
                requirements={"process"},
                idempotency_key=f"{run_id}:task:0",
            )
        )
        if duplicate.id != jobs[0].id:
            raise RuntimeError("idempotency key did not return the original job")
        await worker_a.join()
    finally:
        await asyncio.gather(worker_a.shutdown(), worker_b.shutdown())

    stored = SQLiteJobStore(store_path).list()
    duplicate_executions = sum(count > 1 for count in provider.claimed.values())
    succeeded = sum(job.state.value == "succeeded" for job in stored)
    print(
        f"Result: stored={len(stored)}; succeeded={succeeded}; "
        f"unique provider executions={sum(provider.claimed.values())}; "
        f"duplicate executions={duplicate_executions}; idempotent duplicate={duplicate.id}"
    )
    if succeeded != len(jobs) or duplicate_executions:
        raise RuntimeError("shared-worker run did not preserve exactly one queue claim per job")


if __name__ == "__main__":
    asyncio.run(main())
