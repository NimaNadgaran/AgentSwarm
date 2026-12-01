"""Tests for deadline-aware, adaptive, and fallback scheduling behavior."""

import asyncio
import sys
import unittest
from datetime import datetime, timedelta, timezone
from io import StringIO
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from agentswarm import (
    AdaptiveScheduler,
    Agent,
    AgentPerformance,
    AgentRegistry,
    AgentSwarmConfig,
    DeadlineScheduler,
    ExecutionEngine,
    Job,
    LeastCostScheduler,
    PerformanceScheduler,
    ProviderResult,
    create_scheduler,
    load_agents_csv,
)
from agentswarm.core.schedulers import WeightedRoundRobinScheduler
from agentswarm.providers import BaseProvider


class FailingFirstAgentProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        if agent.id == "agent-a":
            raise RuntimeError("simulated provider outage")
        return ProviderResult(output={"handled_by": agent.id})


class QueueOrderProvider(BaseProvider):
    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.release_blocker = asyncio.Event()
        self.execution_order: list[str] = []

    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        if job.payload == "blocker":
            self.started.set()
            await self.release_blocker.wait()
        else:
            self.execution_order.append(job.payload)
        return ProviderResult(output=job.payload)


class AgentLatencyProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        await asyncio.sleep(0.02 if agent.id == "agent-slow" else 0.001)
        return ProviderResult(output=agent.id)


class AdvancedSchedulerUnitTests(unittest.TestCase):
    def test_adaptive_scheduler_settings_load_from_environment(self) -> None:
        config = AgentSwarmConfig.from_env(
            {
                "AGENTSWARM_SCHEDULER_STRATEGY": "adaptive",
                "AGENTSWARM_SCHEDULER_REFRESH_INTERVAL_SECONDS": "0.25",
                "AGENTSWARM_PRIORITY_AGING_INTERVAL_SECONDS": "4",
            }
        )
        self.assertEqual(config.scheduler_strategy, "adaptive")
        self.assertEqual(config.scheduler_refresh_interval_seconds, 0.25)
        self.assertEqual(config.priority_aging_interval_seconds, 4)

    def test_csv_upload_loads_agent_settings_and_credentials(self) -> None:
        uploaded_csv = StringIO(
            "provider,model,name,capabilities,weight,max_concurrency,"
            "config.base_url,credentials.api_key\n"
            "mock,model-a,worker-a,chat;tools,3,2,https://mock.invalid,test-secret\n"
        )
        agents = load_agents_csv(uploaded_csv)

        self.assertEqual(len(agents), 1)
        self.assertEqual(agents[0].provider, "mock")
        self.assertEqual(agents[0].capabilities, frozenset({"chat", "tools"}))
        self.assertEqual(agents[0].weight, 3)
        self.assertEqual(agents[0].config["base_url"], "https://mock.invalid")
        self.assertEqual(agents[0].credentials["api_key"], "test-secret")

    def test_sample_csv_path_loads_and_failed_import_is_atomic(self) -> None:
        sample_path = Path(__file__).resolve().parents[1] / "examples" / "agents.example.csv"
        self.assertEqual(len(load_agents_csv(sample_path)), 2)

        registry = AgentRegistry()
        invalid_csv = StringIO(
            "provider,id,max_concurrency\n"
            "mock,valid-first,1\n"
            "mock,invalid-second,zero\n"
        )
        with self.assertRaisesRegex(ValueError, "row 3"):
            registry.register_csv(invalid_csv)
        self.assertEqual(len(registry), 0)

    def test_all_builtin_schedulers_can_be_selected_by_name(self) -> None:
        names = (
            "fifo",
            "priority",
            "deadline",
            "round_robin",
            "weighted_round_robin",
            "least_loaded",
            "least_cost",
            "performance",
            "adaptive",
            "capability",
        )
        for name in names:
            with self.subTest(name=name):
                self.assertIsNotNone(create_scheduler(name))

    def test_deadline_scheduler_orders_earliest_due_first(self) -> None:
        scheduler = DeadlineScheduler()
        now = datetime.now(timezone.utc)
        earlier = Job(payload="earlier", deadline=now + timedelta(seconds=10))
        later = Job(payload="later", deadline=now + timedelta(hours=1))
        without_deadline = Job(payload="no deadline")

        keys = [
            (scheduler.queue_key(job, index), job.payload)
            for index, job in enumerate((later, without_deadline, earlier))
        ]
        self.assertEqual(
            [payload for _, payload in sorted(keys)],
            ["earlier", "later", "no deadline"],
        )

    def test_adaptive_priority_ages_waiting_jobs(self) -> None:
        scheduler = AdaptiveScheduler(priority_aging_seconds=10)
        old_low_priority = Job(payload="old", priority=0)
        new_high_priority = Job(payload="new", priority=4)

        old_key = scheduler.queue_key_at(old_low_priority, 0, 0, 50)
        new_key = scheduler.queue_key_at(new_high_priority, 1, 50, 50)

        self.assertLess(old_key, new_key)

    def test_cost_and_performance_schedulers_use_their_signals(self) -> None:
        cheap = Agent(
            provider="mock", id="cheap", cost_per_1k_tokens=0.001, max_concurrency=2
        )
        expensive = Agent(
            provider="mock", id="expensive", cost_per_1k_tokens=0.02, max_concurrency=2
        )
        self.assertIs(
            LeastCostScheduler().select_agent(Job(payload="x"), (expensive, cheap), {}),
            cheap,
        )

        reliable = Agent(provider="mock", id="reliable")
        flaky = Agent(provider="mock", id="flaky")
        performance = {
            reliable.id: AgentPerformance(20, 19, 0.2),
            flaky.id: AgentPerformance(20, 8, 0.01),
        }
        selected = PerformanceScheduler().select_agent_with_metrics(
            Job(payload="x"),
            (flaky, reliable),
            {},
            performance,
        )
        self.assertIs(selected, reliable)

    def test_adaptive_selection_uses_weight_and_cost(self) -> None:
        higher_weight = Agent(
            provider="mock", id="weighted", weight=3, cost_per_1k_tokens=0.001
        )
        lower_weight = Agent(
            provider="mock", id="unweighted", weight=1, cost_per_1k_tokens=0.001
        )
        scheduler = AdaptiveScheduler()
        selected = scheduler.select_agent_with_metrics(
            Job(payload="x"),
            (lower_weight, higher_weight),
            {},
            {},
        )
        self.assertIs(selected, higher_weight)

    def test_weighted_round_robin_honors_agent_weight(self) -> None:
        preferred = Agent(provider="mock", id="a", weight=2)
        other = Agent(provider="mock", id="b", weight=1)
        scheduler = WeightedRoundRobinScheduler()
        selected = [
            scheduler.select_agent(Job(payload=index), (preferred, other), {}).id
            for index in range(3)
        ]
        self.assertEqual(selected.count(preferred.id), 2)
        self.assertEqual(selected.count(other.id), 1)


class AdvancedSchedulerIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_performance_scheduler_learns_and_uses_fast_agents(self) -> None:
        registry = AgentRegistry()
        registry.register(Agent(provider="mock", id="agent-slow"))
        registry.register(Agent(provider="mock", id="agent-fast"))
        engine = ExecutionEngine(
            registry,
            {"mock": AgentLatencyProvider()},
            AgentSwarmConfig(max_concurrency=1, scheduler_strategy="performance"),
        )

        jobs = await engine.run([Job(payload=f"request-{index}") for index in range(4)])

        self.assertEqual(
            {job.assigned_agent_id for job in jobs[:2]},
            {"agent-slow", "agent-fast"},
        )
        self.assertEqual([job.assigned_agent_id for job in jobs[2:]], ["agent-fast", "agent-fast"])
        self.assertLess(
            engine._agent_performance["agent-fast"].average_latency_seconds,
            engine._agent_performance["agent-slow"].average_latency_seconds,
        )

    async def test_provider_failure_falls_back_to_an_untried_agent(self) -> None:
        registry = AgentRegistry()
        registry.register(Agent(provider="mock", id="agent-a", max_concurrency=1))
        registry.register(Agent(provider="mock", id="agent-b", max_concurrency=1))
        engine = ExecutionEngine(
            registry,
            {"mock": FailingFirstAgentProvider()},
            AgentSwarmConfig(
                max_concurrency=1,
                default_max_retries=1,
                scheduler_strategy="fifo",
            ),
        )

        (job,) = await engine.run([Job(payload="fallback")])

        self.assertEqual(job.state.value, "succeeded")
        self.assertEqual(job.attempt_count, 2)
        self.assertEqual(job.assigned_agent_id, "agent-b")
        self.assertEqual(engine._agent_performance["agent-a"].successes, 0)
        self.assertEqual(engine._agent_performance["agent-b"].successes, 1)

    async def test_adaptive_queue_reprioritizes_to_prevent_starvation(self) -> None:
        provider = QueueOrderProvider()
        registry = AgentRegistry()
        registry.register(Agent(provider="mock", id="only-agent", max_concurrency=1))
        engine = ExecutionEngine(
            registry,
            {"mock": provider},
            AgentSwarmConfig(
                max_concurrency=1,
                scheduler_strategy="adaptive",
                scheduler_refresh_interval_seconds=0.003,
                priority_aging_interval_seconds=0.01,
            ),
        )

        await engine.start()
        await engine.submit(Job(payload="blocker"))
        await asyncio.wait_for(provider.started.wait(), timeout=1)
        await engine.submit(Job(payload="old-low-priority", priority=0))
        await asyncio.sleep(0.06)
        await engine.submit(Job(payload="new-high-priority", priority=4))
        await asyncio.sleep(0.02)
        provider.release_blocker.set()
        await engine.join()
        await engine.shutdown()

        self.assertEqual(
            provider.execution_order,
            ["old-low-priority", "new-high-priority"],
        )


if __name__ == "__main__":
    unittest.main()
