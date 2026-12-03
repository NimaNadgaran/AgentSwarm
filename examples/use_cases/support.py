"""Shared helpers for the runnable workflow demonstrations."""

import asyncio
import os
from collections.abc import Iterable
from pathlib import Path

from agentswarm import ExecutionEngine, Job


def delay_scale() -> float:
    """Return the workload multiplier; set it below 1 for a quick smoke run."""
    value = float(os.getenv("AGENTSWARM_DEMO_DELAY_SCALE", "1"))
    if value < 0:
        raise ValueError("AGENTSWARM_DEMO_DELAY_SCALE must not be negative")
    return value


def demo_data_dir() -> Path:
    return Path(os.getenv("AGENTSWARM_DEMO_DATA_DIR", "var/use_cases"))


async def demo_sleep(seconds: float) -> None:
    await asyncio.sleep(seconds * delay_scale())


async def run_with_dashboard(
    engine: ExecutionEngine,
    jobs: Iterable[Job],
    *,
    refresh_interval: float = 0.5,
) -> tuple[Job, ...]:
    stop = asyncio.Event()
    dashboard = asyncio.create_task(
        engine.watch_dashboard(refresh_interval=refresh_interval, stop_event=stop)
    )
    try:
        return await engine.run(jobs)
    finally:
        stop.set()
        await asyncio.gather(dashboard, return_exceptions=True)


def report(jobs: Iterable[Job], engine: ExecutionEngine) -> None:
    completed = tuple(jobs)
    succeeded = sum(job.state.value == "succeeded" for job in completed)
    failed = sum(job.state.value == "failed" for job in completed)
    cancelled = sum(job.state.value == "cancelled" for job in completed)
    snapshot = engine.snapshot()
    print(
        f"\nResult: {succeeded}/{len(completed)} succeeded; "
        f"{failed} failed; {cancelled} cancelled; "
        f"provider attempts={snapshot.provider_attempts}; "
        f"cost=${snapshot.total_cost:.6f}; "
        f"mean latency={snapshot.average_latency_seconds:.3f}s"
    )
