"""Integration coverage for durable execution and worker coordination."""

import asyncio
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from agentswarm import (
    Agent,
    AgentRegistry,
    AgentSwarmConfig,
    ExecutionEngine,
    Job,
    JobState,
    ProviderResult,
    RetryPolicy,
    SQLiteJobStore,
)
from agentswarm.providers import BaseProvider


class CountingProvider(BaseProvider):
    def __init__(self, *, fail_once: bool = False) -> None:
        self.calls: list[str] = []
        self.fail_once = fail_once
        self.failed: set[str] = set()
        self.active = 0
        self.peak_active = 0

    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        self.calls.append(job.id)
        self.active += 1
        self.peak_active = max(self.peak_active, self.active)
        try:
            await asyncio.sleep(0.005)
            if self.fail_once and job.id not in self.failed:
                self.failed.add(job.id)
                raise RuntimeError("temporary provider error")
            return ProviderResult(output={"job_id": job.id})
        finally:
            self.active -= 1


class FirstAgentUnavailableProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        if agent.id == "agent-a":
            raise RuntimeError("agent unavailable")
        return ProviderResult(output=agent.id)


class ReliabilityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.store_path = Path(self.temp_dir.name) / "jobs.sqlite3"

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def make_engine(self, store: SQLiteJobStore, provider: BaseProvider, worker_id: str) -> ExecutionEngine:
        registry = AgentRegistry()
        registry.register(Agent(provider="test", id="agent-1", max_concurrency=2))
        return ExecutionEngine(
            registry,
            {"test": provider},
            AgentSwarmConfig(
                max_concurrency=2,
                default_max_retries=1,
                retry_initial_delay_seconds=0.01,
                retry_max_delay_seconds=0.01,
                retry_jitter_ratio=0,
                worker_poll_interval_seconds=0.005,
                worker_lease_seconds=1,
            ),
            job_store=store,
            worker_id=worker_id,
        )

    def test_retry_backoff_policy_is_exponential_and_bounded(self) -> None:
        policy = RetryPolicy(initial_delay_seconds=1, multiplier=2, max_delay_seconds=3, jitter_ratio=0)
        self.assertEqual([policy.delay(attempt) for attempt in (1, 2, 3, 4)], [1, 2, 3, 3])

    async def test_durable_engine_retries_and_persists_provider_result(self) -> None:
        store = SQLiteJobStore(self.store_path)
        provider = CountingProvider(fail_once=True)
        engine = self.make_engine(store, provider, "retry-worker")
        job = await engine.submit(Job(payload={"prompt": "read?"}, idempotency_key="request-1"))
        await engine.join()
        await engine.shutdown()

        recovered = SQLiteJobStore(self.store_path).get(job.id)
        self.assertEqual(recovered.state, JobState.SUCCEEDED)
        self.assertEqual(recovered.attempt_count, 2)
        self.assertIsInstance(recovered.result, ProviderResult)
        self.assertEqual(len(provider.calls), 2)

    async def test_idempotency_key_returns_existing_job_without_duplicate_work(self) -> None:
        store = SQLiteJobStore(self.store_path)
        first = store.put(Job(payload={"value": 1}, idempotency_key="same-request"))
        duplicate = store.put(Job(payload={"value": 2}, idempotency_key="same-request"))
        self.assertEqual(first.id, duplicate.id)
        self.assertEqual(store.get(first.id).payload, {"value": 1})
        self.assertEqual(len(store.list()), 1)

    async def test_expired_worker_lease_recovers_interrupted_job(self) -> None:
        store = SQLiteJobStore(self.store_path)
        submitted = Job(payload="recover", max_retries=3)
        submitted.transition_to(JobState.QUEUED)
        store.put(submitted)
        first_claim = store.claim("worker-a", 0.5, "fifo")
        self.assertIsNotNone(first_claim)
        running, first_token = first_claim
        running.transition_to(JobState.RUNNING)
        self.assertTrue(store.save(running, "worker-a", first_token))

        await asyncio.sleep(0.55)
        second_claim = store.claim("worker-b", 1, "fifo")
        self.assertIsNotNone(second_claim)
        recovered, _ = second_claim
        self.assertEqual(recovered.id, submitted.id)
        self.assertEqual(recovered.state, JobState.QUEUED)
        self.assertEqual(recovered.attempt_count, 1)

    async def test_recovery_respects_exhausted_retry_limit(self) -> None:
        store = SQLiteJobStore(self.store_path)
        submitted = Job(payload="do not exceed retries", max_retries=0)
        submitted.transition_to(JobState.QUEUED)
        store.put(submitted)
        first_claim = store.claim("worker-a", 0.3, "fifo")
        running, first_token = first_claim
        running.transition_to(JobState.RUNNING)
        self.assertTrue(store.save(running, "worker-a", first_token))
        await asyncio.sleep(0.35)

        recovered, _ = store.claim("worker-b", 1, "fifo")
        self.assertEqual(recovered.state, JobState.FAILED)
        self.assertIn("retry limit is exhausted", recovered.error)

    async def test_new_engine_resumes_jobs_saved_before_restart(self) -> None:
        store = SQLiteJobStore(self.store_path)
        saved = Job(payload={"resume": True}, max_retries=1)
        saved.transition_to(JobState.QUEUED)
        store.put(saved)
        provider = CountingProvider()
        engine = self.make_engine(SQLiteJobStore(self.store_path), provider, "restarted-worker")
        await engine.start()
        try:
            for _ in range(200):
                persisted = store.get(saved.id)
                if persisted.state.is_terminal:
                    break
                await asyncio.sleep(0.01)
        finally:
            await engine.shutdown()

        self.assertEqual(store.get(saved.id).state, JobState.SUCCEEDED)
        self.assertEqual(provider.calls, [saved.id])

    async def test_cancellation_is_persisted_and_releases_waiting_worker(self) -> None:
        store = SQLiteJobStore(self.store_path)
        provider = CountingProvider()
        engine = self.make_engine(store, provider, "cancel-worker")
        await engine.set_agent_available("agent-1", False)
        job = await engine.submit(Job(payload="wait until cancelled"))
        self.assertTrue(await asyncio.wait_for(engine.cancel_job(job.id), timeout=2))
        await asyncio.wait_for(engine.shutdown(), timeout=2)
        self.assertEqual(store.get(job.id).state, JobState.CANCELLED)
        self.assertEqual(provider.calls, [])

    async def test_two_engines_share_queue_without_duplicate_claims(self) -> None:
        store_a = SQLiteJobStore(self.store_path)
        store_b = SQLiteJobStore(self.store_path)
        provider = CountingProvider()
        engine_a = self.make_engine(store_a, provider, "scheduler-a")
        engine_b = self.make_engine(store_b, provider, "scheduler-b")
        jobs = [Job(payload={"number": index}) for index in range(40)]
        await engine_a.start()
        await engine_b.start()
        for job in jobs:
            await engine_a.submit(job)
        await engine_a.join()
        await engine_a.shutdown()
        await engine_b.shutdown()

        self.assertEqual(len(provider.calls), len(jobs))
        self.assertEqual(len(set(provider.calls)), len(jobs))
        self.assertTrue(all(store_a.get(job.id).state is JobState.SUCCEEDED for job in jobs))
        self.assertLessEqual(provider.peak_active, 4)

    async def test_open_circuit_falls_back_to_healthy_agent(self) -> None:
        registry = AgentRegistry()
        registry.register(Agent(provider="test", id="agent-a"))
        registry.register(Agent(provider="test", id="agent-b"))
        engine = ExecutionEngine(
            registry,
            {"test": FirstAgentUnavailableProvider()},
            AgentSwarmConfig(
                max_concurrency=1,
                default_max_retries=1,
                retry_initial_delay_seconds=0,
                retry_max_delay_seconds=0,
                retry_jitter_ratio=0,
                circuit_breaker_failure_threshold=1,
                circuit_breaker_reset_seconds=10,
            ),
        )
        jobs = await engine.run([Job(payload="one"), Job(payload="two")])
        self.assertTrue(all(job.state is JobState.SUCCEEDED for job in jobs))
        self.assertEqual([job.assigned_agent_id for job in jobs], ["agent-b", "agent-b"])


if __name__ == "__main__":
    unittest.main()
