# AgentSwarm

AgentSwarm is a small, provider-agnostic Python framework for scheduling asynchronous jobs across configured agents. Its core provides agent registration, pluggable scheduling, bounded execution, retry/backoff policies, circuit breakers, cancellation, health checks, resource accounting, and an optional durable queue with worker leases.

The core package is an embeddable execution library with no provider-specific runtime dependencies or service/API layer. Implement a `BaseProvider` adapter to connect it to an AI API or local model; `examples/real_agents/` includes opt-in OpenAI and Anthropic adapters for its CSV demonstrations. There is no built-in tool/function registry. Durable execution is opt-in through `JobStore`; standard-library SQLite supports restart recovery and competing processes on one host, while the optional PostgreSQL adapter supports workers on multiple machines.

## Requirements and install

- Python 3.10 or newer
- No runtime dependencies

From the repository root:

```shell
python -m venv .venv
# Activate the environment for your shell, then:
python -m pip install -e .
```

## Quick start

```python
import asyncio

from agentswarm import Agent, AgentRegistry, AgentSwarmConfig, ExecutionEngine, Job
from agentswarm.providers import BaseProvider, ProviderResult


class EchoProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        return ProviderResult(output={"echo": job.payload, "model": agent.model})


async def main() -> None:
    registry = AgentRegistry()
    registry.register(
        Agent(provider="echo", model="local", capabilities={"text"}, max_concurrency=2)
    )
    engine = ExecutionEngine(
        registry,
        {"echo": EchoProvider()},
        AgentSwarmConfig(max_concurrency=4, scheduler_strategy="fifo"),
    )
    jobs = [Job(payload="hello", requirements={"text"}) for _ in range(5)]
    completed = await engine.run(jobs)
    for job in completed:
        print(job.state.value, job.result.output if job.result else job.error)


asyncio.run(main())
```

## Try the examples

After installation, run the 100-job/30-agent concurrency example:

```shell
python examples/basic_execution.py
```

The resource-management example submits 100 simple prompts to five local echo agents and writes detailed output to `var/log/100_jobs.log`:

```shell
python examples/resource_management.py
```

The harness does not make API calls. Its optional `AGENTSWARM_AGENT_{1..5}_API_KEY`, `AGENTSWARM_AGENT_{1..5}_BASE_URL`, and `AGENTSWARM_AGENT_{1..5}_MODEL` environment variables only populate example agent configuration; connect a real adapter before expecting them to be used.

See simulated jobs and agents update live in a terminal with:

```shell
python examples/live_monitor.py
```

`ExecutionEngine.snapshot()` returns JSON-ready, process-scoped metrics and job/agent data. `MonitoringHub.subscribe()` provides structured events for custom terminal or web frontends. Distributed deployments need an external collector to aggregate telemetry from multiple worker processes.

Seven longer workflow projects demonstrate retries and fallback, adaptive cost/performance scheduling, rate and capacity controls, restart recovery, multiple workers, and CSV-configured API agents. The generic CSV runner supports OpenAI Chat Completions-compatible gateways, OpenAI Responses, and Anthropic Messages; other protocols can be added with a `BaseProvider` adapter. See [the use-case guide](examples/USE_CASES.md) for configuration and credentials.

## Scheduling and resource controls

Built-in scheduling strategies are `fifo`, `priority`, `deadline`, `round_robin`, `weighted_round_robin`, `least_loaded`, `least_cost`, `performance`, `adaptive`, and `capability`. Select one in code with `AgentSwarmConfig(scheduler_strategy="adaptive")`, or inject a custom scheduler into the engine. The adaptive strategy combines deadline urgency, priority aging, agent weight, current load, configured price, and observed latency/reliability. When retries are enabled, failed jobs try an untried eligible agent first. The engine enforces global worker concurrency and each agent's effective concurrency, matches job requirements against agent capabilities, and manages request/token windows, estimated cost, health, and availability. API usage limits are configured on each `Agent`; token-limited work needs a positive `Job.estimated_tokens` estimate.

Clients can load an attached CSV path or uploaded text stream with `AgentRegistry.register_csv(...)`; the loader validates the complete file before registering any agents. See [the example CSV](examples/agents.example.csv) and the CSV reference in [TUTORIAL.md](TUTORIAL.md#loading-agent-configurations-from-csv). CSV values populate agent settings and credentials; an installed provider adapter is still required for each `provider` value.

The opt-in HTTP examples accept UTF-8 text attachments alongside a prompt. Pass attachment paths, inline text, or caller-prepared chunks in `Job.payload["attachments"]`; set `estimated_tokens` for the full request and optionally set an agent's `config.max_input_tokens` to enforce that model's input budget. See [the attachment and large-input guide](TUTORIAL.md#text-file-attachments-and-large-inputs). Binary files and provider-native file uploads require a custom `BaseProvider` adapter.

See [TUTORIAL.md](TUTORIAL.md) for the API reference, lifecycle, provider and scheduler extension points, tool-calling guidance, logging, resource behavior, and current limitations.

## Durable and distributed execution

Pass `SQLiteJobStore("agentjobs.sqlite3")` or `PostgresJobStore(connection_factory)` to `ExecutionEngine(..., job_store=...)` to persist submitted jobs, results, retries, idempotency keys, and worker leases. Each engine instance polls and atomically claims ready jobs; expired leases are recovered after a process stops unexpectedly. Configure retry backoff, breaker thresholds, polling, and lease duration through `AgentSwarmConfig`. See [the reliability guide](TUTORIAL.md#9-reliability-and-distributed-workers) for a complete example and storage guarantees.

SQLite is a simple durable option for local and same-host multi-process workers. For workers on separate machines, use the PostgreSQL adapter with a shared database. Do not put a SQLite database on a network share as a production distributed database. Provider calls are at-least-once around crashes and timeouts; pass an idempotency key through to provider APIs that support it. The queue prevents concurrent duplicate claims while a valid lease is held, but cannot make an external side effect exactly-once.

## Package map

```text
src/agentswarm/
  config.py                    framework configuration
  core/                         agents, jobs, execution, scheduling, resources, storage, monitoring
  providers/base.py             provider interface and normalized result
examples/                       runnable examples and sample configuration
  use_cases/                    five simulated production workflows
  real_agents/                  CSV-backed hosted provider workflows
  USE_CASES.md                  use-case guide and API-key setup
tests/                          automated unit and integration tests
docs/PROJECT_OVERVIEW.md         project goals and technical direction
README.md                       quick start and project overview
TUTORIAL.md                     engineer guide and API details
```

## Current limitations

- Without `job_store`, jobs and metrics remain process-local. SQLite persists jobs but is intended for local/same-host use; use a shared transactional backend for multi-machine workers.
- `AgentSwarmConfig.default_max_retries` supplies the retry count for jobs that leave `Job.max_retries` unset; set a job-specific value to override it.
- `Job.deadline` must be timezone-aware and affects deadline/adaptive scheduling strategies.
- `AgentSwarmConfig.provider_options` is a configuration container and is not currently passed to providers by the engine. Use `Agent.config` and `Agent.credentials` in adapters.
- Monitoring events use Python's standard logger `agentswarm.monitoring`; applications choose handlers and levels. The terminal dashboard is in-process. There is no HTTP server or web UI; frontends can consume `ExecutionEngine.snapshot()` and `MonitoringHub.subscribe()`.
- `tests/test_monitoring.py` simulates a provider failure to verify failure metrics and secret redaction. It captures the expected warning in the test, so a normal test run should not print `job.failed` to the PyCharm console.
- Token and cost safeguards depend on estimates. Actual provider usage is reconciled after execution; estimates that are too low can result in usage exceeding a configured budget. In multi-machine deployments, API quotas and resource limits remain local to each engine unless coordinated by an external shared service.

## Development

Run the standard-library test suite from the repository root with `python -m unittest discover -s tests -p "test_*.py"`. Project configuration is in `pyproject.toml`; runtime dependencies are intentionally empty.
