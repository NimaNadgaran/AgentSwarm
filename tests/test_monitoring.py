"""Monitoring API and live-dashboard tests."""

import asyncio
import json
import sys
import unittest
from io import StringIO
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from agentswarm import Agent, AgentRegistry, AgentSwarmConfig, ExecutionEngine, Job
from agentswarm.core.monitoring import MonitoringHub, render_dashboard
from agentswarm.providers import BaseProvider, ProviderResult


class MonitoringProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        await asyncio.sleep(0.025)
        if job.payload == "fail":
            raise RuntimeError(f"provider rejected credential {agent.credentials['api_key']}")
        return ProviderResult(output={"text": "yes"}, usage={"total_tokens": 10})


class MonitoringTests(unittest.IsolatedAsyncioTestCase):
    async def test_snapshot_events_metrics_decisions_and_secret_redaction(self) -> None:
        registry = AgentRegistry()
        registry.register(
            Agent(
                provider="monitor-test",
                id="monitor-agent",
                max_concurrency=2,
                cost_per_1k_tokens=0.01,
                credentials={"api_key": "top-secret-test-key"},
            )
        )
        hub = MonitoringHub(max_events=100)
        received = []
        unsubscribe = hub.subscribe(received.append)
        engine = ExecutionEngine(
            registry,
            {"monitor-test": MonitoringProvider()},
            AgentSwarmConfig(max_concurrency=2, default_max_retries=0),
            monitoring=hub,
        )
        jobs = [
            Job(payload="read", estimated_tokens=100),
            Job(payload="fail", estimated_tokens=100, max_retries=0),
            Job(payload="read", estimated_tokens=100),
        ]

        dashboard_output = StringIO()
        stop_dashboard = asyncio.Event()
        dashboard = asyncio.create_task(
            engine.watch_dashboard(
                refresh_interval=0.005,
                stream=dashboard_output,
                stop_event=stop_dashboard,
            )
        )
        await engine.set_agent_capacity("monitor-agent", 3)
        await engine.set_agent_available("monitor-agent", False)
        await engine.set_agent_available("monitor-agent", True)
        with self.assertLogs("agentswarm.monitoring", level="WARNING") as captured_logs:
            await engine.run(jobs)
        stop_dashboard.set()
        await dashboard
        unsubscribe()
        snapshot = engine.snapshot()

        self.assertEqual(snapshot.submitted_jobs, 3)
        self.assertEqual(snapshot.succeeded_jobs, 2)
        self.assertEqual(snapshot.failed_jobs, 1)
        self.assertEqual(snapshot.provider_attempts, 3)
        self.assertEqual(snapshot.attempt_successes, 2)
        self.assertEqual(snapshot.attempt_failures, 1)
        self.assertEqual(snapshot.running_jobs, 0)
        self.assertEqual(snapshot.free_slots, 2)
        self.assertEqual(snapshot.agents[0].max_concurrency, 3)
        self.assertEqual(len(snapshot.jobs), 3)
        self.assertGreater(snapshot.average_latency_seconds, 0)
        self.assertGreater(snapshot.total_cost, 0)
        self.assertTrue(any(event.event_type == "scheduler.decision" for event in received))
        self.assertTrue(any(event.event_type == "job.failed" for event in received))
        self.assertTrue(any(event.event_type == "agent.capacity_changed" for event in received))
        self.assertTrue(any(event.event_type == "agent.paused" for event in received))
        self.assertTrue(any(event.event_type == "agent.resumed" for event in received))
        decision = next(event for event in received if event.event_type == "scheduler.decision")
        with self.assertRaises(TypeError):
            decision.details["signals"]["active_jobs"] = 10
        self.assertTrue(all("top-secret-test-key" not in event.message for event in received))

        serialized = snapshot.to_json()
        json.loads(serialized)
        self.assertNotIn("top-secret-test-key", serialized)
        self.assertIn("[REDACTED]", serialized)
        self.assertTrue(any("job.failed" in message for message in captured_logs.output))
        self.assertTrue(all("top-secret-test-key" not in message for message in captured_logs.output))
        terminal = render_dashboard(snapshot, width=100)
        self.assertIn("AGENTS", terminal)
        self.assertIn("RECENT JOBS", terminal)
        self.assertIn("scheduler.decision", terminal)
        self.assertIn("running", dashboard_output.getvalue())
        self.assertIn("succeeded", dashboard_output.getvalue())


if __name__ == "__main__":
    unittest.main()
