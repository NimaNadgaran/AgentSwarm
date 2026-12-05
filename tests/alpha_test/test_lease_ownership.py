"""Regression coverage for stale durable-worker leases."""

import asyncio
import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from agentswarm import Agent, AgentRegistry, AgentSwarmConfig, ExecutionEngine, Job, JobState, ProviderResult
from agentswarm.providers import BaseProvider


class _CountingProvider(BaseProvider):
    def __init__(self) -> None:
        self.calls = 0

    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        self.calls += 1
        return ProviderResult(output="done")


class _LeaseStore:
    def heartbeat(self, *_args) -> bool:
        return False


class LeaseOwnershipTests(unittest.IsolatedAsyncioTestCase):
    async def test_does_not_start_provider_when_running_state_cannot_be_persisted(self) -> None:
        provider = _CountingProvider()
        registry = AgentRegistry()
        agent = Agent(provider="test", id="agent-1")
        registry.register(agent)
        engine = ExecutionEngine(registry, {"test": provider})
        engine._persist_job = AsyncMock(return_value=False)
        job = Job(payload="work")
        job.transition_to(JobState.QUEUED)

        await engine._execute(job)

        self.assertEqual(job.state, JobState.CANCELLED)
        self.assertEqual(provider.calls, 0)
        snapshot = engine.resource_snapshot(agent.id)
        self.assertEqual(snapshot.active_jobs, 0)
        self.assertEqual(snapshot.requests_last_minute, 0)
        self.assertEqual(snapshot.tokens_last_minute, 0)
        self.assertEqual(snapshot.total_cost, 0)

    async def test_cancels_provider_task_after_lease_ownership_is_lost(self) -> None:
        provider = _CountingProvider()
        registry = AgentRegistry()
        registry.register(Agent(provider="test", id="agent-1"))
        engine = ExecutionEngine(
            registry,
            {"test": provider},
            AgentSwarmConfig(worker_lease_seconds=0.3),
            job_store=_LeaseStore(),
        )
        started = asyncio.Event()

        async def in_flight() -> None:
            started.set()
            await asyncio.Event().wait()

        task = asyncio.create_task(in_flight())
        engine._provider_tasks["job-1"] = task
        await started.wait()
        await engine._heartbeat("job-1", "worker-1", "lease-token")

        with self.assertRaises(asyncio.CancelledError):
            await task


if __name__ == "__main__":
    unittest.main()
