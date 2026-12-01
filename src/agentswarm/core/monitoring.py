"""Structured monitoring data and a dependency-free live terminal dashboard."""

from __future__ import annotations

import asyncio
import json
import logging
import shutil
import sys
import textwrap
from collections import OrderedDict, defaultdict, deque
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from types import MappingProxyType
from time import monotonic
from typing import Any, Callable, Mapping, TextIO

from agentswarm.core.agent import Agent
from agentswarm.core.job import Job
from agentswarm.core.resources import ResourceManager
from agentswarm.core.states import JobState

logger = logging.getLogger("agentswarm.monitoring")


def _timestamp() -> datetime:
    return datetime.now(timezone.utc)


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    return value


def _plain(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_plain(item) for item in value]
    return value


@dataclass(frozen=True, slots=True)
class JobEvent:
    sequence: int
    timestamp: datetime
    event_type: str
    job_id: str | None = None
    agent_id: str | None = None
    state: str | None = None
    message: str = ""
    details: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "sequence": self.sequence,
            "timestamp": self.timestamp.isoformat(),
            "event_type": self.event_type,
            "job_id": self.job_id,
            "agent_id": self.agent_id,
            "state": self.state,
            "message": self.message,
            "details": _plain(self.details),
        }


@dataclass(frozen=True, slots=True)
class JobTelemetry:
    job_id: str
    state: str
    priority: int
    agent_id: str | None
    attempts: int
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    latency_seconds: float | None
    cost: float
    error: str | None

    def to_dict(self) -> dict[str, Any]:
        value = asdict(self)
        for name in ("created_at", "started_at", "finished_at"):
            if value[name] is not None:
                value[name] = value[name].isoformat()
        return value


@dataclass(frozen=True, slots=True)
class AgentTelemetry:
    agent_id: str
    name: str
    provider: str
    model: str | None
    healthy: bool
    available: bool
    active_jobs: int
    max_concurrency: int
    free_slots: int
    requests_last_minute: int
    tokens_last_minute: int
    attempts: int
    successes: int
    failures: int
    success_rate: float
    average_latency_seconds: float
    p95_latency_seconds: float
    total_cost: float

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class EngineSnapshot:
    generated_at: datetime
    scheduler: str
    scope: str
    uptime_seconds: float
    worker_count: int
    worker_limit: int
    agent_capacity: int
    active_jobs: int
    free_slots: int
    queue_depth: int
    submitted_jobs: int
    queued_jobs: int
    running_jobs: int
    succeeded_jobs: int
    failed_jobs: int
    cancelled_jobs: int
    retrying_jobs: int
    provider_attempts: int
    attempt_successes: int
    attempt_failures: int
    success_rate: float
    average_latency_seconds: float
    p95_latency_seconds: float
    total_cost: float
    agents: tuple[AgentTelemetry, ...]
    jobs: tuple[JobTelemetry, ...]
    recent_events: tuple[JobEvent, ...]

    @property
    def utilization(self) -> float:
        capacity = min(self.agent_capacity, self.worker_limit)
        return self.active_jobs / capacity if capacity else 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "generated_at": self.generated_at.isoformat(),
            "scheduler": self.scheduler,
            "scope": self.scope,
            "uptime_seconds": self.uptime_seconds,
            "worker_count": self.worker_count,
            "worker_limit": self.worker_limit,
            "agent_capacity": self.agent_capacity,
            "active_jobs": self.active_jobs,
            "free_slots": self.free_slots,
            "queue_depth": self.queue_depth,
            "submitted_jobs": self.submitted_jobs,
            "queued_jobs": self.queued_jobs,
            "running_jobs": self.running_jobs,
            "succeeded_jobs": self.succeeded_jobs,
            "failed_jobs": self.failed_jobs,
            "cancelled_jobs": self.cancelled_jobs,
            "retrying_jobs": self.retrying_jobs,
            "provider_attempts": self.provider_attempts,
            "attempt_successes": self.attempt_successes,
            "attempt_failures": self.attempt_failures,
            "success_rate": self.success_rate,
            "average_latency_seconds": self.average_latency_seconds,
            "p95_latency_seconds": self.p95_latency_seconds,
            "total_cost": self.total_cost,
            "utilization": self.utilization,
            "agents": [agent.to_dict() for agent in self.agents],
            "jobs": [job.to_dict() for job in self.jobs],
            "recent_events": [event.to_dict() for event in self.recent_events],
        }

    def to_json(self, *, indent: int | None = None) -> str:
        return json.dumps(self.to_dict(), indent=indent, ensure_ascii=False)


@dataclass(slots=True)
class _AgentStats:
    attempts: int = 0
    successes: int = 0
    failures: int = 0
    latency_samples: deque[float] = field(default_factory=lambda: deque(maxlen=2048))

    @property
    def average_latency(self) -> float:
        return sum(self.latency_samples) / len(self.latency_samples) if self.latency_samples else 0.0

    @property
    def p95_latency(self) -> float:
        if not self.latency_samples:
            return 0.0
        ordered = sorted(self.latency_samples)
        return ordered[max(0, int(len(ordered) * 0.95 + 0.999) - 1)]


class MonitoringHub:
    """In-process metrics and bounded event stream, suitable for UI/API adapters.

    Event listeners run synchronously on the engine's calling thread and should
    enqueue work rather than perform blocking I/O.
    """

    def __init__(self, *, max_events: int = 1000, max_job_records: int = 10000) -> None:
        if max_events < 1 or max_job_records < 1:
            raise ValueError("monitor history limits must be positive")
        self._events: deque[JobEvent] = deque(maxlen=max_events)
        self._jobs: OrderedDict[str, JobTelemetry] = OrderedDict()
        self._max_job_records = max_job_records
        self._state_counts: dict[str, int] = defaultdict(int)
        self._agent_stats: dict[str, _AgentStats] = defaultdict(_AgentStats)
        self._event_sequence = 0
        self._submitted = 0
        self._succeeded = 0
        self._failed = 0
        self._cancelled = 0
        self._attempts = 0
        self._attempt_successes = 0
        self._attempt_failures = 0
        self._latency_samples: deque[float] = deque(maxlen=4096)
        self._listeners: dict[int, Callable[[JobEvent], None]] = {}
        self._listener_sequence = 0
        self._started_at = monotonic()

    def subscribe(self, listener: Callable[[JobEvent], None]) -> Callable[[], None]:
        """Subscribe to events; return a function that removes this listener."""
        self._listener_sequence += 1
        listener_id = self._listener_sequence
        self._listeners[listener_id] = listener

        def unsubscribe() -> None:
            self._listeners.pop(listener_id, None)

        return unsubscribe

    def record(
        self,
        event_type: str,
        *,
        job: Job | None = None,
        agent_id: str | None = None,
        message: str = "",
        details: Mapping[str, Any] | None = None,
    ) -> JobEvent:
        """Add one structured event without storing prompts or credentials."""
        state = job.state.value if job is not None else None
        if job is not None:
            previous = self._jobs.get(job.id)
            previous_state = previous.state if previous else None
            if previous_state != state:
                if previous_state is not None:
                    self._state_counts[previous_state] = max(0, self._state_counts[previous_state] - 1)
                self._state_counts[state] += 1
                if event_type == "job.succeeded":
                    self._succeeded += 1
                elif event_type == "job.failed":
                    self._failed += 1
                elif event_type == "job.cancelled":
                    self._cancelled += 1
            if event_type == "job.submitted":
                self._submitted += 1
            self._remember_job(job)

        self._event_sequence += 1
        event = JobEvent(
            sequence=self._event_sequence,
            timestamp=_timestamp(),
            event_type=event_type,
            job_id=job.id if job else None,
            agent_id=agent_id or (job.assigned_agent_id if job else None),
            state=state,
            message=message,
            details=_freeze(dict(details or {})),
        )
        self._events.append(event)
        level = logging.WARNING if event_type in {"job.failed", "agent.unhealthy"} else logging.INFO
        logger.log(level, "%s %s", event_type, message, extra={"agentswarm": event.to_dict()})
        for listener in tuple(self._listeners.values()):
            try:
                listener(event)
            except Exception:
                logger.exception("monitor listener failed")
        return event

    def record_execution(self, agent_id: str, latency_seconds: float, succeeded: bool) -> None:
        """Record provider-attempt metrics, including attempts that will retry."""
        latency = max(0.0, latency_seconds)
        stats = self._agent_stats[agent_id]
        stats.attempts += 1
        stats.successes += int(succeeded)
        stats.failures += int(not succeeded)
        stats.latency_samples.append(latency)
        self._attempts += 1
        self._attempt_successes += int(succeeded)
        self._attempt_failures += int(not succeeded)
        self._latency_samples.append(latency)

    def record_decision(
        self,
        *,
        job: Job,
        scheduler: str,
        selected_agent_id: str,
        eligible_agent_ids: tuple[str, ...],
        explanation: str,
        signals: Mapping[str, Any] | None = None,
    ) -> JobEvent:
        return self.record(
            "scheduler.decision",
            job=job,
            agent_id=selected_agent_id,
            message=explanation,
            details={
                "scheduler": scheduler,
                "selected_agent_id": selected_agent_id,
                "eligible_agent_ids": list(eligible_agent_ids),
                "signals": dict(signals or {}),
            },
        )

    def snapshot(
        self,
        agents: tuple[Agent, ...],
        resources: ResourceManager,
        *,
        scheduler: str,
        worker_count: int,
        worker_limit: int,
        queue_depth: int,
        error_redactor: Callable[[str], str] | None = None,
    ) -> EngineSnapshot:
        """Return an immutable process-scoped snapshot for terminals and frontends."""
        agent_rows = []
        for agent in agents:
            resource = resources.snapshot(agent)
            stats = self._agent_stats[agent.id]
            agent_rows.append(AgentTelemetry(
                agent_id=agent.id,
                name=agent.name or agent.id,
                provider=agent.provider,
                model=agent.model,
                healthy=resource.healthy,
                available=resource.available,
                active_jobs=resource.active_jobs,
                max_concurrency=resource.max_concurrency,
                free_slots=max(0, resource.max_concurrency - resource.active_jobs),
                requests_last_minute=resource.requests_last_minute,
                tokens_last_minute=resource.tokens_last_minute,
                attempts=stats.attempts,
                successes=stats.successes,
                failures=stats.failures,
                success_rate=stats.successes / stats.attempts if stats.attempts else 0.0,
                average_latency_seconds=stats.average_latency,
                p95_latency_seconds=stats.p95_latency,
                total_cost=resource.total_cost,
            ))
        active = sum(agent.active_jobs for agent in agent_rows)
        capacity = sum(agent.max_concurrency for agent in agent_rows)
        enabled_free = sum(agent.free_slots for agent in agent_rows if agent.available and agent.healthy)
        latency = tuple(self._latency_samples)
        return EngineSnapshot(
            generated_at=_timestamp(),
            scheduler=scheduler,
            scope="process",
            uptime_seconds=max(0.0, monotonic() - self._started_at),
            worker_count=worker_count,
            worker_limit=worker_limit,
            agent_capacity=capacity,
            active_jobs=active,
            free_slots=min(enabled_free, max(0, worker_limit - active)),
            queue_depth=max(queue_depth, self._state_counts[JobState.QUEUED.value] + self._state_counts[JobState.RETRYING.value]),
            submitted_jobs=self._submitted,
            queued_jobs=self._state_counts[JobState.QUEUED.value],
            running_jobs=self._state_counts[JobState.RUNNING.value],
            succeeded_jobs=self._succeeded,
            failed_jobs=self._failed,
            cancelled_jobs=self._cancelled,
            retrying_jobs=self._state_counts[JobState.RETRYING.value],
            provider_attempts=self._attempts,
            attempt_successes=self._attempt_successes,
            attempt_failures=self._attempt_failures,
            success_rate=self._attempt_successes / self._attempts if self._attempts else 0.0,
            average_latency_seconds=sum(latency) / len(latency) if latency else 0.0,
            p95_latency_seconds=self._percentile(latency, 0.95),
            total_cost=sum(agent.total_cost for agent in agent_rows),
            agents=tuple(agent_rows),
            jobs=tuple(self._redact_job(job, error_redactor) for job in self._jobs.values()),
            recent_events=tuple(self._events),
        )

    def _remember_job(self, job: Job) -> None:
        latency = None
        if job.started_at is not None and job.finished_at is not None:
            latency = max(0.0, (job.finished_at - job.started_at).total_seconds())
        self._jobs[job.id] = JobTelemetry(
            job_id=job.id,
            state=job.state.value,
            priority=job.priority,
            agent_id=job.assigned_agent_id,
            attempts=job.attempt_count,
            created_at=job.created_at,
            started_at=job.started_at,
            finished_at=job.finished_at,
            latency_seconds=latency,
            cost=job.cost,
            error=job.error,
        )
        self._jobs.move_to_end(job.id)
        while len(self._jobs) > self._max_job_records:
            _, evicted = self._jobs.popitem(last=False)
            if evicted.state in {JobState.PENDING.value, JobState.QUEUED.value, JobState.RUNNING.value, JobState.RETRYING.value}:
                self._state_counts[evicted.state] = max(0, self._state_counts[evicted.state] - 1)

    @staticmethod
    def _redact_job(job: JobTelemetry, redactor: Callable[[str], str] | None) -> JobTelemetry:
        if job.error is None or redactor is None:
            return job
        return JobTelemetry(
            job_id=job.job_id,
            state=job.state,
            priority=job.priority,
            agent_id=job.agent_id,
            attempts=job.attempts,
            created_at=job.created_at,
            started_at=job.started_at,
            finished_at=job.finished_at,
            latency_seconds=job.latency_seconds,
            cost=job.cost,
            error=redactor(job.error),
        )

    @staticmethod
    def _percentile(values: tuple[float, ...], percentile: float) -> float:
        if not values:
            return 0.0
        ordered = sorted(values)
        index = max(0, min(len(ordered) - 1, int(len(ordered) * percentile + 0.999) - 1))
        return ordered[index]


def render_dashboard(snapshot: EngineSnapshot, *, width: int | None = None) -> str:
    """Render a stable, plain-text dashboard suitable for a terminal or log."""
    terminal_width = max(80, width or shutil.get_terminal_size((120, 24)).columns)
    bar_width = 20
    utilization = min(1.0, max(0.0, snapshot.utilization))
    filled = int(bar_width * utilization)
    lines = [
        f"AgentSwarm live monitor | {snapshot.generated_at.astimezone().strftime('%Y-%m-%d %H:%M:%S %Z')} | {snapshot.scheduler} | {snapshot.scope} scope",
        "=" * min(terminal_width, 120),
        f"Jobs  submitted {snapshot.submitted_jobs} | queue {snapshot.queue_depth} | running {snapshot.running_jobs} | retrying {snapshot.retrying_jobs} | done {snapshot.succeeded_jobs} | failed {snapshot.failed_jobs} | cancelled {snapshot.cancelled_jobs}",
        f"Capacity  [{'#' * filled}{'-' * (bar_width - filled)}] {utilization:>5.1%} | active {snapshot.active_jobs} | free {snapshot.free_slots} | workers {snapshot.worker_count}/{snapshot.worker_limit} | agent slots {snapshot.agent_capacity}",
        f"Health  success {snapshot.success_rate:.1%} | attempts {snapshot.provider_attempts} ({snapshot.attempt_successes} ok / {snapshot.attempt_failures} failed) | latency avg/p95 {snapshot.average_latency_seconds:.3f}/{snapshot.p95_latency_seconds:.3f}s | cost ${snapshot.total_cost:.6f}",
        "",
        "AGENTS",
        f"{'ID':<22} {'STATUS':<12} {'ACTIVE':>8} {'FREE':>6} {'OK/FAIL':>12} {'P95':>9} {'COST':>12}",
    ]
    for agent in snapshot.agents:
        status = "offline" if not agent.healthy else "paused" if not agent.available else "working" if agent.active_jobs else "ready"
        lines.append(
            f"{agent.agent_id[:21]:<22} {status:<12} {agent.active_jobs:>3}/{agent.max_concurrency:<4} {agent.free_slots:>6} "
            f"{agent.successes}/{agent.failures:>5} {agent.p95_latency_seconds:>8.3f}s ${agent.total_cost:>10.6f}"
        )
    lines.extend(["", "RECENT JOBS"])
    recent_jobs = tuple(snapshot.jobs)[-8:]
    if recent_jobs:
        lines.append(f"{'JOB':<38} {'STATE':<11} {'AGENT':<22} {'ATTEMPTS':>8} {'LATENCY':>10} {'COST':>11}")
        for job in reversed(recent_jobs):
            latency = f"{job.latency_seconds:.3f}s" if job.latency_seconds is not None else "-"
            lines.append(
                f"{job.job_id[:37]:<38} {job.state:<11} {(job.agent_id or '-'): <22.22} "
                f"{job.attempts:>8} {latency:>10} ${job.cost:>9.6f}"
            )
    else:
        lines.append("No jobs observed yet.")
    lines.extend(["", "RECENT EVENTS"])
    if snapshot.recent_events:
        for event in tuple(snapshot.recent_events)[-6:][::-1]:
            stamp = event.timestamp.astimezone().strftime("%H:%M:%S")
            subject = event.job_id or event.agent_id or "system"
            prefix = f"{stamp} {event.event_type:<22} {subject[:36]:<37} "
            lines.append(prefix + (textwrap.shorten(event.message, width=max(20, terminal_width - len(prefix)), placeholder="…") if event.message else ""))
    else:
        lines.append("Waiting for work...")
    lines.append("Press Ctrl+C in the hosting application to stop monitoring.")
    return "\n".join(lines)


async def watch_engine(
    engine: Any,
    *,
    refresh_interval: float = 0.5,
    stream: TextIO | None = None,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Continuously draw an engine's telemetry snapshot in the current terminal."""
    if refresh_interval <= 0:
        raise ValueError("refresh_interval must be greater than 0")
    output = stream or sys.stdout
    interactive = bool(getattr(output, "isatty", lambda: False)())
    last_signature: tuple[Any, ...] | None = None
    try:
        while stop_event is None or not stop_event.is_set():
            snapshot = engine.snapshot()
            rendered = render_dashboard(snapshot)
            if interactive:
                output.write("\x1b[2J\x1b[H")
                output.write(rendered)
                output.write("\n")
                output.flush()
            else:
                signature = (
                    snapshot.queue_depth,
                    snapshot.running_jobs,
                    snapshot.succeeded_jobs,
                    snapshot.failed_jobs,
                    snapshot.cancelled_jobs,
                    tuple((job.job_id, job.state, job.attempts) for job in snapshot.jobs),
                    tuple((agent.agent_id, agent.active_jobs, agent.healthy, agent.available) for agent in snapshot.agents),
                    snapshot.recent_events[-1].sequence if snapshot.recent_events else 0,
                )
                if signature != last_signature:
                    output.write(rendered + "\n\n")
                    output.flush()
                    last_signature = signature
            try:
                if stop_event is None:
                    await asyncio.sleep(refresh_interval)
                else:
                    await asyncio.wait_for(stop_event.wait(), timeout=refresh_interval)
            except asyncio.TimeoutError:
                pass
        final_snapshot = engine.snapshot()
        final_render = render_dashboard(final_snapshot)
        if interactive:
            output.write("\x1b[2J\x1b[H")
        output.write(final_render + "\n")
        output.flush()
    except asyncio.CancelledError:
        raise
