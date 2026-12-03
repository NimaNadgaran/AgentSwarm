"""CSV loading, capability-targeted prompts, and safe real/demo provider wiring."""

import argparse
import asyncio
import os
from pathlib import Path

from agentswarm import Agent, AgentRegistry, AgentSwarmConfig, ExecutionEngine, Job
from agentswarm.providers import BaseProvider, ProviderResult
from examples.real_agents.providers import ConfiguredHTTPProvider


class DryRunProvider(BaseProvider):
    async def execute(self, job: Job, agent: Agent) -> ProviderResult:
        await asyncio.sleep(0.1)
        return ProviderResult(
            output={"dry_run": True, "agent": agent.name, "task": job.payload["prompt"]},
            usage={"input_tokens": 20, "output_tokens": 10, "total_tokens": 30},
        )


TASKS = {
    "task:summary": "Summarize AgentSwarm in one short sentence.",
    "task:classify": "Classify this as framework, provider, or scheduler: AgentSwarm.",
}


async def run_csv_workflow(
    csv_path: Path,
    provider_name: str,
    provider: BaseProvider,
    credential_env: str,
    *,
    dry_run: bool = False,
) -> tuple[Job, ...]:
    registry = AgentRegistry()
    agents = registry.register_csv(csv_path)
    if not agents:
        raise ValueError(f"no agents found in {csv_path}")
    if any(agent.provider != provider_name for agent in agents):
        raise ValueError(f"all rows in {csv_path.name} must use provider={provider_name!r}")

    if not dry_run:
        api_key = os.getenv(credential_env, "")
        for agent in agents:
            csv_key = agent.credentials.get("api_key", "")
            key = csv_key or api_key
            if not key:
                raise RuntimeError(
                    f"Set {credential_env}; CSV credentials.api_key fields are intentionally blank."
                )
            agent.credentials = {**agent.credentials, "api_key": key}
    else:
        provider = DryRunProvider()

    jobs = []
    for agent in agents:
        task_capabilities = sorted(
            capability for capability in agent.capabilities if capability in TASKS
        )
        if len(task_capabilities) != 1:
            raise ValueError(
                f"agent {agent.id!r} must have exactly one supported task capability"
            )
        capability = task_capabilities[0]
        jobs.append(
            Job(
                payload={
                    "prompt": TASKS[capability],
                    "instructions": "Be accurate and answer in one short sentence.",
                },
                requirements={capability},
                estimated_tokens=160,
                max_retries=0,
                timeout_seconds=60,
            )
        )

    engine = ExecutionEngine(
        registry,
        {provider_name: provider},
        AgentSwarmConfig(
            max_concurrency=max(1, len(agents)),
            scheduler_strategy="capability",
            default_max_retries=0,
        ),
    )
    completed = await engine.run(jobs)
    for job in completed:
        assigned = registry.get(job.assigned_agent_id) if job.assigned_agent_id else None
        output = job.result.output if isinstance(job.result, ProviderResult) else job.error
        print(
            f"state={job.state.value} agent={assigned.name if assigned else 'unassigned'} "
            f"model={assigned.model if assigned else '-'} cost=${job.cost:.6f} output={output}"
        )
    print(
        f"CSV agents={len(agents)}; jobs={len(completed)}; "
        f"succeeded={sum(job.state.value == 'succeeded' for job in completed)}; "
        f"total cost=${engine.snapshot().total_cost:.6f}; dry_run={dry_run}"
    )
    return completed


def parse_dry_run() -> bool:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="validate CSV routing without contacting a provider or requiring API keys",
    )
    return parser.parse_args().dry_run


async def run_configured_csv(csv_path: Path, *, dry_run: bool = False) -> tuple[Job, ...]:
    """Run agents from any CSV using each row's api_protocol and endpoint settings."""
    registry = AgentRegistry()
    agents = registry.register_csv(csv_path)
    if not agents:
        raise ValueError(f"no agents found in {csv_path}")
    for agent in agents:
        task_capabilities = sorted(
            capability for capability in agent.capabilities if capability in TASKS
        )
        if len(task_capabilities) != 1:
            raise ValueError(
                f"agent {agent.id!r} must have exactly one supported task capability"
            )
    providers: dict[str, BaseProvider] = {
        provider_name: ConfiguredHTTPProvider()
        for provider_name in {agent.provider for agent in agents}
    }
    if dry_run:
        providers = {provider_name: DryRunProvider() for provider_name in providers}

    jobs = []
    for agent in agents:
        capability = next(
            capability for capability in agent.capabilities if capability in TASKS
        )
        jobs.append(
            Job(
                payload={
                    "prompt": TASKS[capability],
                    "instructions": "Be accurate and answer in one short sentence.",
                },
                requirements={capability},
                estimated_tokens=160,
                max_retries=0,
                timeout_seconds=60,
            )
        )
    engine = ExecutionEngine(
        registry,
        providers,
        AgentSwarmConfig(
            max_concurrency=max(1, len(agents)),
            scheduler_strategy="capability",
            default_max_retries=0,
        ),
    )
    completed = await engine.run(jobs)
    for job in completed:
        assigned = registry.get(job.assigned_agent_id) if job.assigned_agent_id else None
        output = job.result.output if isinstance(job.result, ProviderResult) else job.error
        print(
            f"state={job.state.value} agent={assigned.name if assigned else 'unassigned'} "
            f"provider={assigned.provider if assigned else '-'} "
            f"model={assigned.model if assigned else '-'} output={output}"
        )
    print(
        f"CSV agents={len(agents)}; jobs={len(completed)}; "
        f"succeeded={sum(job.state.value == 'succeeded' for job in completed)}; "
        f"total cost=${engine.snapshot().total_cost:.6f}; dry_run={dry_run}"
    )
    return completed
