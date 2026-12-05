# AgentSwarm Engineer Tutorial

This guide describes the repository as it is implemented today. AgentSwarm is an embeddable Python library: applications define agents and provider adapters, submit `Job` objects, then inspect their states and results. Execution can use the default process-local queue or an optional durable `JobStore`. AgentSwarm does not make provider-specific API calls on its own.

## 1. Set up and run

Use Python 3.10 or newer. The package has no runtime dependencies.

```shell
python -m venv .venv
# Activate the virtual environment for your shell.
python -m pip install -e .
python examples/basic_execution.py
python examples/resource_management.py
python examples/live_monitor.py
python -m unittest discover -s tests -p "test_*.py" -v
```

The first example executes 100 jobs across 30 agents with a local demo adapter. The resource-management example executes 100 simple prompts across five local echo agents and logs to `var/log/100_jobs.log`. It does not make network requests. Its example API environment variables do not activate an API provider. Generated logs and local runtime data under `var/` are ignored by Git.

`tests/test_reliability_live.py` starts two independent worker processes against one temporary SQLite database. It exercises 60 durable submissions, an idempotent duplicate, recovery of an expired worker lease, and concurrent completion. PostgreSQL's adapter is not covered by a live database test unless you configure a PostgreSQL service separately.

The live monitor example uses simulated providers and makes no network calls. It runs a small workload, updates an interactive terminal, and prints changed snapshots when stdout is redirected.

## 2. Architecture and code layout

The main flow is:

1. Build `Agent` resources and register them with `AgentRegistry`.
2. Implement one or more `BaseProvider` adapters and map their provider names to instances.
3. Create an `ExecutionEngine` with a config and optional scheduler.
4. Submit `Job` objects. The engine queues them, matches capabilities, waits for resource availability, and runs provider calls in a bounded worker pool.
5. Read each job's final state, result, error, assigned agent, attempts, and cost.

The public API is re-exported from `agentswarm`. Implementation modules are under `src/agentswarm/core`, with the provider contract in `src/agentswarm/providers/base.py`. `AgentRegistry` is protected by a thread lock; job execution and resource coordination use `asyncio` primitives.

## 3. Core models and attributes

### `Agent`

```python
Agent(
    provider="my-provider",
    model="model-name",
    name="worker-east",
    capabilities={"text", "summarize"},
    weight=2,
    max_concurrency=3,
    requests_per_minute=60,
    tokens_per_minute=100_000,
    cost_per_1k_tokens=0.002,
    cost_limit=5.0,
    config={"base_url": "https://provider.example"},
    credentials={"api_key": "..."},
)
```

| Attribute | Meaning |
| --- | --- |
| `provider` | Required key used to find the adapter in the engine's provider map. |
| `model` | Optional adapter-specific model name. |
| `id` | Stable identifier, generated as a UUID unless supplied. |
| `name` | Optional human-readable label. |
| `capabilities` | Set of strings an agent supports. All job requirements must be present. |
| `weight` | Positive integer used by weighted round robin; defaults to `1`. |
| `max_concurrency` | Maximum simultaneous calls for this agent unless changed by a live override. Defaults to `1`. |
| `requests_per_minute` | Optional rolling 60-second request cap. |
| `tokens_per_minute` | Optional rolling 60-second token cap. Jobs require a positive token estimate to use a token-limited agent. |
| `cost_per_1k_tokens` | Optional rate used to estimate and account for costs. |
| `cost_limit` | Optional cumulative cost ceiling for this engine's in-memory accounting. |
| `enabled` | Static on/off switch used by resource allocation. |
| `config` | Non-secret adapter-specific settings. |
| `credentials` | Secret adapter-specific settings; excluded from the dataclass representation, but still your responsibility to source and protect. |

Limits must be positive when set; cost rates and budgets may be zero but not negative. `capabilities` is normalized to a `frozenset`.

### `Job`

```python
Job(
    payload={"text": "Summarize this"},
    priority=10,
    requirements={"text", "summarize"},
    max_retries=2,
    timeout_seconds=20,
    estimated_tokens=800,
    config={"temperature": 0},
)
```

| Attribute | Meaning |
| --- | --- |
| `payload` | Arbitrary input interpreted by the selected provider. |
| `id` | Generated UUID, or caller-supplied unique identifier. IDs must be unique within an engine. |
| `priority` | Integer used by the priority scheduler; larger values run first. |
| `requirements` | Capabilities that must be a subset of an eligible agent's capabilities. |
| `deadline` | Optional timezone-aware datetime used by deadline and adaptive scheduling. |
| `max_retries` | Number of additional provider attempts after the initial attempt. If omitted, the engine uses `AgentSwarmConfig.default_max_retries` (default `2`). |
| `timeout_seconds` | Optional timeout for an individual provider attempt. |
| `estimated_tokens` | Token reservation estimate; required and positive for token-limited agents. Use a realistic upper bound. |
| `config` | Per-job options read by the adapter. |
| `state` | Lifecycle state, initially `PENDING`. The engine updates it. |
| `assigned_agent_id` | ID of the last agent assigned. Cleared between retry attempts. |
| `attempt_count` | Number of attempts started. |
| `result` | On success, the returned `ProviderResult` object. |
| `cost` | Cost accounted for this job using observed usage or estimate fallback. |
| `error` | Last provider/engine error message for failed or retrying work. |
| `created_at`, `started_at`, `finished_at` | UTC lifecycle timestamps; `started_at` marks the first attempt. |
| `idempotency_key` | Optional caller-stable key; a durable store returns the existing job if the same key is submitted again. |

Valid state transitions are `PENDING -> QUEUED -> RUNNING`; a running job can become `SUCCEEDED`, `FAILED`, `CANCELLED`, or `RETRYING`. Retrying jobs return to `QUEUED`. Success, failure, and cancellation are terminal. `transition_to` checks that transitions are valid, so application code should generally let the engine manage lifecycle state.

### `AgentSwarmConfig`

`AgentSwarmConfig` is immutable after construction:

| Attribute | Default | Meaning |
| --- | --- | --- |
| `max_concurrency` | `16` | Number of engine worker tasks and global upper bound on provider calls. |
| `default_max_retries` | `2` | Default number of additional attempts for jobs that do not specify `max_retries`. |
| `scheduler_strategy` | `"fifo"` | Name of a built-in scheduler when no scheduler object is passed. |
| `health_check_interval_seconds` | `30.0` | Time between background health-check sweeps. |
| `scheduler_refresh_interval_seconds` | `1.0` | How often adaptive queue priorities are recomputed. |
| `priority_aging_interval_seconds` | `15.0` | How long an adaptive queued job waits to gain one priority point. |
| `provider_options` | `{}` | Reserved for adapter configuration; the engine does not currently consume it. |
| `retry_initial_delay_seconds`, `retry_multiplier`, `retry_max_delay_seconds`, `retry_jitter_ratio` | `0.25`, `2`, `30`, `0.1` | Exponential retry delay settings with bounded delay and jitter. Set jitter to `0` for deterministic timing in tests. |
| `circuit_breaker_failure_threshold`, `circuit_breaker_reset_seconds` | `5`, `30` | Per-engine/per-agent circuit opens after consecutive call failures, then allows a single half-open probe after the reset interval. |
| `worker_lease_seconds`, `worker_poll_interval_seconds` | `60`, `0.1` | Durable worker lease heartbeat lifetime and idle queue polling interval. |

`AgentSwarmConfig.from_env()` also reads `AGENTSWARM_RETRY_INITIAL_DELAY_SECONDS`, `AGENTSWARM_RETRY_MULTIPLIER`, `AGENTSWARM_RETRY_MAX_DELAY_SECONDS`, `AGENTSWARM_RETRY_JITTER_RATIO`, `AGENTSWARM_CIRCUIT_BREAKER_FAILURE_THRESHOLD`, `AGENTSWARM_CIRCUIT_BREAKER_RESET_SECONDS`, `AGENTSWARM_WORKER_LEASE_SECONDS`, and `AGENTSWARM_WORKER_POLL_INTERVAL_SECONDS`. Explicit constructor arguments are often easier to validate in application configuration. Do not put secrets in environment values that may be logged.

## Loading agent configurations from CSV

Use `AgentRegistry.register_csv(path)` for a local file. For a browser upload, pass a decoded text stream such as `io.StringIO`; parse and validate the upload before you persist it. The import is atomic: if a row is invalid or any agent ID conflicts, none of the CSV rows are registered.

```python
from io import StringIO

from agentswarm import AgentRegistry

uploaded_text = """provider,model,name,capabilities,weight,max_concurrency,requests_per_minute,tokens_per_minute,cost_per_1k_tokens,cost_limit,enabled,config.base_url,credentials.api_key
my-provider,model-a,worker-a,chat;tools,2,3,60,100000,0.002,5,true,https://api.example.invalid,read-from-secret-store
"""

registry = AgentRegistry()
agents = registry.register_csv(StringIO(uploaded_text))
```

`load_agents_csv(source)` is also available when you want to inspect or transform the parsed agents before registering them. `source` may be a filesystem path or text stream. Headers are case-insensitive. Required and supported columns:

| Column | Behavior |
| --- | --- |
| `provider` | Required. Must match a provider key given to `ExecutionEngine`. |
| `id`, `model`, `name` | Optional identity/model fields. ID is generated if omitted. |
| `capabilities` | Optional semicolon-separated values, for example `chat;tools`. |
| `weight` | Optional positive integer for weighted round robin; defaults to `1`. |
| `max_concurrency`, `requests_per_minute`, `tokens_per_minute` | Optional positive integer limits. |
| `cost_per_1k_tokens`, `cost_limit` | Optional non-negative decimal values. |
| `enabled` | Optional `true`/`false`, `yes`/`no`, or `1`/`0` value. |
| `config.<key>` | Any number of adapter settings; values are passed to the adapter as strings. |
| `credentials.<key>` | Any number of secret fields, such as `credentials.api_key`; values are strings. |

The example at `examples/agents.example.csv` contains blank credential cells and placeholder endpoints. Keep real API keys in a protected upload flow or secret manager, restrict access to the uploaded file, and never commit real credentials. The CSV loader does not interpolate environment variables or create provider adapters. The engine can only schedule an imported agent when the corresponding adapter is registered under the same provider name.

### `ProviderResult`

Provider adapters return `ProviderResult(output, usage={}, metadata={})`. `output` is the user-facing result. Put numeric usage values such as `input_tokens`, `output_tokens`, or `total_tokens` in `usage`; resource accounting uses `total_tokens`, or sums input and output counts. `metadata` can hold non-secret provider details such as a request ID or finish reason. If execution returns anything other than `ProviderResult`, the job fails with a type error.

### Text file attachments and large inputs

The optional HTTP adapters in `examples/real_agents/providers.py` accept UTF-8 text attachments in addition to the prompt. An attachment may be a file path, inline text, or a list of chunks prepared by your application. For example, four chunks of about 500 tokens each can be passed as one attachment:

```python
Job(
    payload={
        "prompt": "Summarize the attached report and cite its chunk numbers.",
        "instructions": "Be concise and flag uncertainty.",
        "attachments": [{
            "name": "report.txt",
            "chunks": [chunk_1, chunk_2, chunk_3, chunk_4],
        }],
    },
    # Include prompt, attachment, and expected output in the estimate.
    estimated_tokens=2_200,
)
```

The adapter labels chunks in the request, reads path attachments as UTF-8, and rejects unreadable or oversized attachments with a clear job error. Path and inline-text attachments are limited to 10 MB each by default; set the agent's `config.max_attachment_bytes` to change that limit. Text is included with the prompt in requests to OpenAI Responses, Chat Completions-compatible, and Anthropic Messages APIs. These examples do not upload binary files or call provider file-storage APIs; implement those provider-specific formats in a custom adapter.

Large-input models can accept a larger input budget through the agent's adapter config. For example, set `config={"max_input_tokens": 200_000}` for a model whose documented input limit is 200,000 tokens. When this guard is configured, provide `Job.estimated_tokens`; the adapter rejects jobs whose request estimate exceeds the limit before making a request. This is a caller-supplied estimate, not an exact tokenizer measurement; include the prompt, attachment, and expected output and leave headroom. The guard therefore errs on the safe side near a model's context limit. The estimate also drives `tokens_per_minute` reservations and cost accounting. Provider-reported usage is reconciled after completion.

If an input does not fit a model's context, split the source into smaller chunks and submit separate jobs (or use a map/reduce workflow that summarizes chunks before a final synthesis job). Provider errors include the HTTP status, a next step, and available structured provider fields such as error code, request parameter, and message; credential-like values are redacted. Invalid response fields identify their exact location. HTTP 413 errors point to request size, 429 errors point to quota/rate limits, and network, timeout, and malformed-response errors identify the failure category. `ExecutionEngine.run()` still returns completed jobs for inspection through their `state` and `error` fields. Respect retry/backoff settings for transient failures; repeatedly retrying a request that exceeds the context limit will not make it fit.

## 4. Providers and function/tool calling

An adapter implements `execute(job, agent)` and may override `health_check(agent)`:

```python
from agentswarm import Agent, Job, ProviderResult
from agentswarm.providers import BaseProvider


class MyProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        # Translate job.payload/job.config and agent.model/config/credentials
        # into your provider SDK call, then normalize the response.
        response = await your_async_client.call(
            model=agent.model,
            input=job.payload,
            api_key=agent.credentials["api_key"],
        )
        return ProviderResult(
            output=response.output,
            usage={"input_tokens": response.input_tokens,
                   "output_tokens": response.output_tokens},
            metadata={"request_id": response.request_id},
        )

    async def health_check(self, agent: Agent) -> bool:
        return await your_async_client.is_ready(agent)
```

`your_async_client` above is a placeholder for a real SDK client. Register the adapter using the same provider key as the agents:

```python
engine = ExecutionEngine(registry, {"my-provider": MyProvider()}, config)
```

There is no built-in function/tool calling interface, tool schema, tool registry, or tool execution loop. For now, implement the provider's native tool loop inside `execute`, validate tool inputs and authorize side effects there, and return the final normalized output. Alternatively, model each tool action as a separate `Job` handled by a provider you control. Keep provider-specific response parsing inside adapters so the rest of the application consumes one `ProviderResult` shape.

## 5. Submitting and managing work

For finite batches, `run()` is the compact interface:

```python
jobs = [Job(payload={"text": text}, max_retries=2) for text in inputs]
completed = await engine.run(jobs)
```

`run()` validates pending state and unique IDs, starts workers, submits the batch, waits for completion, then shuts the engine down. It returns the submitted jobs in input order. Individual provider errors are recorded on jobs; inspect `state` and `error` instead of expecting every provider failure to raise from `run()`.

For incremental work, use the lifecycle explicitly:

```python
await engine.start()
job = await engine.submit(Job(payload="hello"))
await engine.join()
print(engine.get_job(job.id).result)
await engine.shutdown()
```

`join()` waits for queued jobs and their retries. `list_jobs()` returns submitted jobs in submission order. A job can be cancelled with `await engine.cancel_job(job_id)`; it returns `False` for unknown or terminal jobs and `True` if cancellation was requested. A timeout applies per attempt. Cancellation of an asyncio task is cooperative, so provider adapters should propagate cancellation and clean up resources in `finally` blocks.

Do not call `run()` when you need to keep accepting work afterward: it shuts down the engine at the end. Create another engine or use the explicit `start`/`submit`/`join`/`shutdown` lifecycle for long-lived processing.

## 6. Scheduling

`AgentSwarmConfig.scheduler_strategy` selects a built-in policy. This lets each application choose its policy in code; each engine owns the selected scheduler instance and its state. The scheduler both supplies a queue key and selects one of the agents the resource manager has already deemed available.

| Strategy | Queue order | Agent selection |
| --- | --- | --- |
| `fifo` | Submission order | Stable agent ID order. |
| `priority` | Higher `Job.priority` first; submission order breaks ties. | Stable agent ID order. |
| `deadline` | Earliest deadline first; jobs without a deadline follow dated jobs. Deadlines affect order but do not expire or cancel jobs. | Stable agent ID order. |
| `round_robin` | Submission order | Rotates across available agents in stable ID order. |
| `weighted_round_robin` | Submission order | Uses smooth weighted rotation; agents with larger `Agent.weight` receive proportionally more selections. |
| `least_loaded` | Submission order | Lowest active/capacity ratio, then active count, then ID. |
| `least_cost` | Submission order | Lowest configured token price, then least loaded. Unpriced agents are fallback candidates. |
| `performance` | Submission order | First samples unmeasured agents, then prefers observed reliability, latency, and current load. |
| `adaptive` | Aging-adjusted priority and deadline urgency; queued keys refresh periodically. | Combines weight, load, configured cost, observed success rate, and latency. |
| `capability` | Submission order | Among capability-eligible agents, fewest extra capabilities, then load. |

Capability filtering always happens before selection: every `job.requirements` item must be in `agent.capabilities`. The scheduler only chooses among agents with remaining concurrency, health, availability, request, token, and cost capacity.

Choose an algorithm directly when building an engine:

```python
config = AgentSwarmConfig(scheduler_strategy="weighted_round_robin")
engine = ExecutionEngine(registry, providers, config)
```

Alternatively, inject a scheduler class instance such as `LeastCostScheduler()` using `ExecutionEngine(..., scheduler=LeastCostScheduler())`. Each engine owns its scheduler instance and its selection state. When `max_retries` is enabled, the engine prefers an eligible agent the job has not tried before; if all eligible agents have been tried, it falls back to any currently eligible agent. Queue ordering comes from the selected scheduler's `queue_key`; adaptive queue keys are recalculated every `scheduler_refresh_interval_seconds`.

For a custom policy, subclass `BaseScheduler`, implement `select_agent(job, available_agents, active_by_agent) -> Agent`, and optionally override `queue_key(job, sequence) -> tuple[int, int]`. For observed performance feedback, override `select_agent_with_metrics(..., performance)`; for time-sensitive queue ordering, override `queue_key_at(...)` and set `needs_queue_refresh` to `True`. Pass an instance as the keyword-only `scheduler` argument to `ExecutionEngine`. Return one of the supplied `available_agents`; the resource manager rejects an unavailable selection.

## 7. Resource management and agent health

- **Concurrency:** Global worker count is `AgentSwarmConfig.max_concurrency`; per-agent capacity is `Agent.max_concurrency`. Effective capacity is the lower bound when the engine is considering actual runnable work. `await engine.set_agent_capacity(agent_id, n)` changes an agent's live capacity override; values must be at least one.
- **Availability:** Set `Agent.enabled=False` before execution to disable it, or use `await engine.set_agent_available(agent_id, False)` to pause/resume scheduling at runtime.
- **Request limits:** `requests_per_minute` is enforced over a rolling 60-second window; jobs wait for an expired slot when capacity may become available.
- **Token limits:** `tokens_per_minute` uses rolling estimated reservations and is reconciled with provider usage at completion. Jobs without a positive `estimated_tokens`, or estimates larger than an agent's full limit, cannot use that agent. If no eligible agent can ever fit the job, the job fails with a resource-limit error.
- **Cost:** `cost_per_1k_tokens` converts reported token usage into cost; `cost_limit` limits cumulative per-agent cost accounted by this engine. Estimates reserve cost while calls are active, then actual reported usage (or estimate fallback) is accounted on release.
- **Health:** `start()` runs initial health checks and starts a periodic health loop. An unhealthy agent is excluded from scheduling. Override `BaseProvider.health_check`; call `await engine.refresh_health()` to force a sweep.
- **Inspection:** `engine.resource_snapshot(agent_id)` returns active jobs, effective concurrency, requests/tokens in the current minute, total cost, health, and availability.

These limits are in-memory safeguards rather than a distributed quota service. Estimates should be conservative. If an adapter omits usage, accounting falls back to the job estimate; if actual usage exceeds the estimate, the difference is only known after the call and may exceed the budget or rolling token cap. A cost cap is therefore not a guarantee against provider-side overage when usage estimates/reports are inaccurate.

## 8. Logging and observability

Each engine exposes a `MonitoringHub` as `engine.monitoring`. It records bounded structured job events, provider-attempt metrics, and scheduler decisions. `engine.snapshot()` returns an immutable `EngineSnapshot` with queue/state counts, worker and agent capacity, free slots, health/availability, per-agent attempts and latency, total cost, recent jobs, and recent events. Call `snapshot.to_dict()` or `snapshot.to_json()` to feed a web UI or an external metrics exporter. `monitoring.subscribe(callback)` receives new `JobEvent` values; use the returned unsubscribe function to detach the listener. The hub retains a bounded event and job history, while attempt and terminal counters are cumulative for the process lifetime.

The built-in terminal UI uses only the standard library. Run `python examples/live_monitor.py` to watch a simulated workload, or start it beside your own asynchronous batch:

```python
dashboard = asyncio.create_task(engine.watch_dashboard(refresh_interval=0.5))
try:
    results = await engine.run(jobs)
finally:
    dashboard.cancel()
    await asyncio.gather(dashboard, return_exceptions=True)
```

For a custom frontend, read `engine.snapshot()` periodically or subscribe to events and refresh snapshots as needed. Metrics and live capacity are process-scoped; a multi-worker dashboard needs an external collector/aggregation layer. There is no built-in HTTP server or web UI. Events use Python's standard `logging` logger `agentswarm.monitoring`, so the application controls log handlers and levels. For example, configure standard logging at application startup and set this logger's level to choose how much monitoring output to display:

```python
import logging

logging.basicConfig(level=logging.INFO)
logging.getLogger("agentswarm.monitoring").setLevel(logging.WARNING)
```

Monitoring omits job payloads and redacts configured agent credential values from captured error text. Continue to avoid logging authorization headers, prompts, or raw provider responses in adapters. `tests/test_monitoring.py` deliberately simulates a provider failure to verify failure metrics and credential redaction; it captures the expected `WARNING` with `assertLogs`, so a normal test run should not print `job.failed` to the PyCharm console. The standalone resource-management example writes its own console and file records under `var/log/`.

## 9. Reliability and distributed workers

Durable execution is optional. Leave `job_store` unset for the simple in-memory queue. To persist jobs and let separate engine instances compete for work, inject the same store implementation into each engine:

```python
from agentswarm import (
    AgentRegistry,
    AgentSwarmConfig,
    ExecutionEngine,
    Job,
    SQLiteJobStore,
)

store = SQLiteJobStore("var/agentjobs.sqlite3")
config = AgentSwarmConfig(
    max_concurrency=8,
    default_max_retries=3,
    scheduler_strategy="priority",
    retry_initial_delay_seconds=0.5,
    retry_multiplier=2,
    retry_max_delay_seconds=20,
    retry_jitter_ratio=0.15,
    circuit_breaker_failure_threshold=4,
    circuit_breaker_reset_seconds=30,
    worker_lease_seconds=60,
)
engine = ExecutionEngine(registry, providers, config, job_store=store)

await engine.start()
job = await engine.submit(
    Job(payload={"prompt": "Read this"}, idempotency_key="customer-request-184")
)
await engine.join()
print(engine.get_job(job.id).state, engine.get_job(job.id).result)
await engine.shutdown()
```

Restarting an engine with the same store resumes ready jobs. Multiple engine processes using the same transactional store atomically claim jobs with expiring leases and heartbeats; a crashed worker's lease eventually expires and another worker recovers the job. A stable `Job.idempotency_key` deduplicates repeated submissions. The built-in stores are durable: `SQLiteJobStore` uses only the Python standard library and is appropriate for local queues and same-host competing processes. For workers on separate machines, use the built-in PostgreSQL store with a shared database:

```shell
python -m pip install "agentswarm[postgres]"
```

```python
import os
import psycopg
from agentswarm import PostgresJobStore

store = PostgresJobStore(
    lambda: psycopg.connect(os.environ["AGENTSWARM_DATABASE_URL"])
)
engine = ExecutionEngine(registry, providers, config, job_store=store)
```

All workers must use the same database and compatible agent/provider configuration. Do not put a SQLite database on a network share as a production distributed database.

The built-in stores persist JSON-compatible job payloads, config, results, lifecycle state, and retry time. Credentials and provider client objects do not belong in job payloads; load secrets from each worker's secret manager/environment and configure the local agent registry on every worker. Durable distributed queue ordering is implemented for `fifo`, `priority`, and `deadline`; other scheduling strategies currently fall back to FIFO claim order while still selecting agents locally with the configured scheduler. Custom `JobStore` implementations own their distributed ordering policy.

Retries use bounded exponential backoff plus configurable jitter. A job's explicit `max_retries` wins over the engine default. A per-engine/per-agent circuit breaker stops assigning work to an agent after repeated provider failures, allows one probe after its reset interval, and lets scheduler fallback choose another eligible agent. Circuit state and resource counters are local to each engine. If an API quota or agent concurrency limit must be global across machines, the shared backend must also implement shared quota/capacity coordination; SQLite-backed queue leases alone do not create global API quota limits.

The worker lease prevents two live workers from claiming the same job at once. A provider can still complete a side effect and lose its response before the job result is committed; after lease recovery the call may happen again. This is at-least-once execution, not exactly-once delivery. Pass the job's idempotency key to provider APIs that support idempotent requests, and make your provider operation safe to retry. Do not shorten the lease below typical provider call durations unless heartbeat connectivity is reliable. `shutdown(cancel_pending=False)` stops local workers while leaving unfinished durable jobs available for lease-based recovery; call `join()` first when you want to drain work. Explicit job cancellation is persisted.

`RetryPolicy` and `CircuitBreaker` are public components in `agentswarm`; the engine uses settings from `AgentSwarmConfig` by default. A host may use a custom `JobStore` conforming to `put`, `claim`, `save`, `heartbeat`, `get`, `list`, and `cancel`. Claims must be atomic and guarded by a unique lease token; writes by stale lease owners must be rejected.

## 10. Practical engineering guidance

- Keep `provider` names stable and use exactly the same key in the provider mapping.
- Give capabilities concise, consistent names; requirements are exact set membership, not fuzzy matching.
- Choose global and per-agent concurrency based on provider quotas and adapter connection limits.
- Provide conservative token estimates for every job routed to token-limited agents.
- Set `max_retries` only for failures that are safe to repeat. Provider-side operations should use idempotency keys where possible because a timeout may happen after the provider performed the request.
- Keep adapters asynchronous and use async clients. A synchronous/blocking SDK call blocks the event loop unless moved to a worker thread.
- Treat `Agent.credentials` as secrets, load them from a secret manager or environment, and never include them in logs or `metadata`.
- Define a timeout for provider calls when the service requires bounded latency, and make the adapter clean up correctly on timeout/cancellation.
- Use `set_agent_available` for planned maintenance; use health checks for service readiness. These are separate signals.
- Inspect final state for every job. `run()` completes the batch even when individual jobs fail.

## 11. Workflow example projects

The project contains five longer simulated workflows and two optional hosted-provider workflows. Read [examples/USE_CASES.md](examples/USE_CASES.md) for all commands and expected behavior. The simulations cover retries and fallback, adaptive cost/performance selection, API rate limits, health checks, dynamic capacity and availability, SQLite restart recovery, multi-engine queue claims, idempotency, and monitoring dashboards.

The CSV examples each load two configured agents and submit one small capability-targeted job per agent. Their API keys are not stored in the CSV files: set `OPENAI_API_KEY` or `ANTHROPIC_API_KEY` in the environment before running. Append `--dry-run` to validate CSV parsing and agent assignment without making network calls. Live calls can be billed by the provider. Update CSV model names and rough cost estimates to match the models and pricing in your own account.

Set `AGENTSWARM_DEMO_DELAY_SCALE=0.001` to run the five simulated workflows as quick smoke tests. This disables realistic pacing; use the default scale to watch their longer workflow and rate-limited behavior. Example databases are stored under `var/use_cases/` unless `AGENTSWARM_DEMO_DATA_DIR` points elsewhere.

## 12. Current scope and limitations

- Without a `JobStore`, jobs remain in process memory. SQLite supports same-host competing workers; PostgreSQL supports shared multi-machine workers.
- Resource capacity, health, breaker state, API quotas, and cost accounting remain local to each engine. A distributed deployment requiring hard global limits needs those controls in its shared backend/provider gateway.
- Execution is at-least-once when a worker crashes after a provider side effect but before saving the result. Use provider-supported idempotency keys for side-effecting calls.
- There is no built-in Redis store adapter, monitoring web service, or TypeScript SDK. PostgreSQL is the built-in shared multi-machine store; other queue/database services require an application-provided `JobStore` implementation.
- There are no built-in provider integrations or first-class function/tool calling APIs.
- `Job.deadline` is used by the deadline and adaptive scheduling policies.
- `AgentSwarmConfig.provider_options` is not currently consumed by `ExecutionEngine`.
- Monitoring counters are in-memory and process-scoped; applications own persistence and cross-worker aggregation.
- Resource usage and cost rely on estimates and provider-reported usage, so provider quota systems remain authoritative.
