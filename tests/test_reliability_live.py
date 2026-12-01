"""Process-level reliability test using independent workers and durable storage."""

import asyncio
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from agentswarm import (
    Agent,
    AgentRegistry,
    AgentSwarmConfig,
    ExecutionEngine,
    Job,
    JobState,
    SQLiteJobStore,
)
from agentswarm.providers import BaseProvider, ProviderResult


class ProcessTestProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        await asyncio.sleep(0.02)
        return ProviderResult(
            output={"job_id": job.id, "worker_pid": os.getpid()}
        )


async def _worker_main(database_path: str, expected_jobs: int) -> None:
    store = SQLiteJobStore(database_path)
    registry = AgentRegistry()
    registry.register(Agent(provider="process-test", id="worker-agent", max_concurrency=3))
    engine = ExecutionEngine(
        registry,
        {"process-test": ProcessTestProvider()},
        AgentSwarmConfig(
            max_concurrency=3,
            default_max_retries=2,
            worker_poll_interval_seconds=0.005,
            worker_lease_seconds=30,
            retry_initial_delay_seconds=0.01,
            retry_max_delay_seconds=0.05,
            retry_jitter_ratio=0,
        ),
        job_store=store,
    )
    await engine.start()
    try:
        while True:
            jobs = await asyncio.to_thread(store.list)
            if len(jobs) >= expected_jobs and all(job.state.is_terminal for job in jobs):
                return
            await asyncio.sleep(0.01)
    finally:
        await engine.shutdown()


class RealReliabilityIntegrationTests(unittest.TestCase):
    def test_independent_processes_resume_and_claim_durable_jobs_once(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database_path = str(Path(directory) / "agentjobs.sqlite3")
            store = SQLiteJobStore(database_path)
            interrupted = Job(payload={"prompt": "recover after worker crash"}, max_retries=2)
            interrupted.transition_to(JobState.QUEUED)
            store.put(interrupted)
            claimed, lease_token = store.claim("worker-that-crashed", 0.2, "fifo")
            self.assertEqual(claimed.id, interrupted.id)
            claimed.transition_to(JobState.RUNNING)
            self.assertTrue(store.save(claimed, "worker-that-crashed", lease_token))
            time.sleep(0.3)

            jobs = [
                Job(
                    payload={"prompt": "Read this?", "index": index},
                    max_retries=2,
                    idempotency_key=f"request-{index}",
                )
                for index in range(60)
            ]
            for job in jobs:
                job.transition_to(JobState.QUEUED)
                store.put(job)

            duplicate = store.put(
                Job(payload={"prompt": "duplicate"}, idempotency_key="request-0")
            )
            self.assertEqual(duplicate.id, jobs[0].id)
            self.assertEqual(len(store.list()), 61)

            expected_jobs = 61
            worker_script = str(Path(__file__).resolve())
            workers = [
                subprocess.Popen(
                    [sys.executable, worker_script, "worker", database_path, str(expected_jobs)],
                    cwd=ROOT,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                )
                for _ in range(2)
            ]
            try:
                outputs = []
                for process in workers:
                    output, _ = process.communicate(timeout=30)
                    outputs.append(output)
                    self.assertEqual(process.returncode, 0, output)
            finally:
                for process in workers:
                    if process.poll() is None:
                        process.kill()
                        process.wait(timeout=5)

            completed = store.list()
            self.assertEqual(len(completed), expected_jobs)
            self.assertTrue(all(job.state is JobState.SUCCEEDED for job in completed))
            self.assertTrue(all(job.result.output["job_id"] == job.id for job in completed))
            worker_pids = {job.result.output["worker_pid"] for job in completed}
            self.assertGreaterEqual(len(worker_pids), 2, f"only these worker processes handled jobs: {worker_pids}")
            self.assertTrue(
                all(job.attempt_count == 1 for job in completed if job.id != interrupted.id),
                [(job.id, job.state.value, job.attempt_count, job.error) for job in completed],
            )
            recovered = next(job for job in completed if job.id == interrupted.id)
            self.assertEqual(recovered.attempt_count, 2)
            self.assertTrue(all("Traceback" not in output for output in outputs))
            print(
                f"Integration results: {len(completed)} succeeded; "
                f"{len(worker_pids)} worker processes; 1 expired lease recovered; "
                "duplicate idempotency key reused the original job."
            )


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "worker":
        asyncio.run(_worker_main(sys.argv[2], int(sys.argv[3])))
    else:
        unittest.main()
