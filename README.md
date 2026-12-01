# AgentSwarm

AgentSwarm is a provider-agnostic Python framework for registering execution
agents and submitting work as jobs. It includes bounded asynchronous execution
and pluggable scheduling policies.

## Package layout

```text
src/agentswarm/
  core/
    agent.py       execution resource model
    job.py         work item and lifecycle transitions
    registry.py    thread-safe agent registry
    engine.py      async queue, workers, retries, and cancellation
    schedulers.py  job ordering and agent selection policies
    states.py      job states and allowed transitions
  providers/
    base.py        asynchronous provider contract and result type
  config.py        framework settings and environment loading
```

Provider implementations subclass `BaseProvider` and implement
`execute(job, agent)`. The engine applies capability matching before scheduling
and enforces both the global concurrency setting and each agent's
`max_concurrency`. `ResourceManager` also enforces per-minute request and token
limits, tracks token-based costs, supports live capacity and availability
changes, and uses provider health checks to keep unhealthy agents out of
scheduling. Jobs sent to token-limited agents must set `estimated_tokens` so
the engine can reserve budget before calling the provider.

Built-in scheduler names are `fifo`, `priority`, `round_robin`, `least_loaded`,
and `capability`. Custom policies subclass `BaseScheduler` and are passed to
`ExecutionEngine`.

Run the 100-job, 30-agent example after installing the package with
`pip install -e .`, then execute `python examples/basic_execution.py`.

Run `python tests/run_100_jobs.py` for a local 100-job run across five agents.
It writes per-job and per-agent results to `tests/run.log`. Optional per-agent
API settings can be supplied through `AGENTSWARM_AGENT_1_API_KEY`,
`AGENTSWARM_AGENT_1_BASE_URL`, and `AGENTSWARM_AGENT_1_MODEL` (and similarly
for agents 2 through 5); the local test provider does not make API calls.
