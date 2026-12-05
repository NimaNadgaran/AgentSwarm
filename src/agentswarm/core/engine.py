"""Asynchronous job queue and execution engine."""

import asyncio
import heapq
from itertools import count
from time import perf_counter
from typing import Callable, Iterable, Mapping
from uuid import uuid4

from agentswarm.config import AgentSwarmConfig
from agentswarm.core.agent import Agent
from agentswarm.core.job import Job
from agentswarm.core.monitoring import EngineSnapshot, MonitoringHub, watch_engine
from agentswarm.core.registry import AgentRegistry
from agentswarm.core.resources import ResourceLease, ResourceManager, ResourceSnapshot
from agentswarm.core.reliability import CircuitBreaker, RetryPolicy
from agentswarm.core.schedulers import (
    AgentPerformance,
    BaseScheduler,
    create_scheduler,
)
from agentswarm.core.states import JobState
from agentswarm.core.storage import JobStore
from agentswarm.providers.base import BaseProvider, ProviderResult


class NoEligibleAgentError(RuntimeError):
    """Raised when no registered provider can satisfy a job."""


class _ReprioritizablePriorityQueue(asyncio.PriorityQueue):
    """Priority queue that can refresh keys without changing join accounting."""

    def reprioritize(
        self,
        key_for: Callable[
            [tuple[int, int, Job | object]], tuple[int, int, Job | object]
        ],
    ) -> None:
        self._queue[:] = [key_for(item) for item in self._queue]
        heapq.heapify(self._queue)


class ExecutionEngine:
    """Schedule jobs across registered agents with bounded concurrency."""

    _STOP = object()

    def __init__(
        self,
        registry: AgentRegistry,
        providers: Mapping[str, BaseProvider],
        config: AgentSwarmConfig | None = None,
        *,
        scheduler: BaseScheduler | None = None,
        job_store: JobStore | None = None,
        worker_id: str | None = None,
        monitoring: MonitoringHub | None = None,
    ) -> None:
        self.registry = registry
        self.providers = dict(providers)
        self.config = config or AgentSwarmConfig()
        self.scheduler = scheduler or create_scheduler(
            self.config.scheduler_strategy,
            priority_aging_seconds=self.config.priority_aging_interval_seconds,
        )
        self.job_store = job_store
        self.worker_id = worker_id or f"worker-{uuid4()}"
        self.monitoring = monitoring or MonitoringHub()
        self.retry_policy = RetryPolicy(
            self.config.retry_initial_delay_seconds,
            self.config.retry_multiplier,
            self.config.retry_max_delay_seconds,
            self.config.retry_jitter_ratio,
        )
        self._circuit_breakers = {
            agent.id: CircuitBreaker(
                self.config.circuit_breaker_failure_threshold,
                self.config.circuit_breaker_reset_seconds,
            )
            for agent in registry.list()
        }
        self._job_leases: dict[str, tuple[str, str]] = {}
        self._lease_heartbeats: dict[str, asyncio.Task[None]] = {}
        self._persistent_stop = asyncio.Event()
        self.resource_manager = ResourceManager()
        self._queue: _ReprioritizablePriorityQueue = _ReprioritizablePriorityQueue()
        self._sequence = count()
        self._jobs: dict[str, Job] = {}
        self._enqueued_at: dict[str, float] = {}
        self._queue_sequences: dict[str, int] = {}
        self._attempted_agents: dict[str, set[str]] = {}
        self._agent_performance: dict[str, AgentPerformance] = {}
        self._provider_tasks: dict[str, asyncio.Task[ProviderResult]] = {}
        self._retry_tasks: set[asyncio.Task[None]] = set()
        self._workers: list[asyncio.Task[None]] = []
        self._health_task: asyncio.Task[None] | None = None
        self._scheduler_task: asyncio.Task[None] | None = None
        self._start_lock = asyncio.Lock()
        self._started = False
        self._closed = False

    async def start(self) -> None:
        """Start the bounded worker pool."""
        async with self._start_lock:
            if self._closed:
                raise RuntimeError("execution engine is closed")
            if self._started:
                return
            await self.refresh_health()
            self._started = True
            self._workers = [
                asyncio.create_task(
                    self._persistent_worker(index) if self.job_store is not None else self._worker(),
                    name=f"agentswarm-worker-{index}",
                )
                for index in range(self.config.max_concurrency)
            ]
            self._health_task = asyncio.create_task(
                self._health_loop(), name="agentswarm-health-check"
            )
            if self.scheduler.needs_queue_refresh:
                self._scheduler_task = asyncio.create_task(
                    self._scheduler_loop(), name="agentswarm-scheduler-refresh"
                )

    async def submit(self, job: Job) -> Job:
        """Add a pending job to the priority queue."""
        if self._closed:
            raise RuntimeError("execution engine is closed")
        if job.state is not JobState.PENDING:
            raise ValueError("only pending jobs can be submitted")
        if job.id in self._jobs:
            raise ValueError(f"job already submitted: {job.id}")

        await self.start()
        if job.max_retries is None:
            job.max_retries = self.config.default_max_retries
        job.transition_to(JobState.QUEUED)
        if self.job_store is not None:
            try:
                stored = await asyncio.to_thread(self.job_store.put, job)
            except Exception:
                job.state = JobState.PENDING
                raise
            self._jobs[stored.id] = stored
            self.monitoring.record("job.submitted", job=stored, message="Job accepted")
            return stored
        self._jobs[job.id] = job
        await self._enqueue(job)
        self.monitoring.record("job.submitted", job=job, message="Job accepted")
        return job

    async def run(self, jobs: Iterable[Job]) -> tuple[Job, ...]:
        """Submit jobs, process them, and stop workers after the queue drains."""
        job_list = tuple(jobs)
        seen_ids: set[str] = set()
        for job in job_list:
            if job.state is not JobState.PENDING:
                raise ValueError(f"job {job.id} is not pending")
            if job.id in seen_ids or job.id in self._jobs:
                raise ValueError(f"duplicate job id: {job.id}")
            seen_ids.add(job.id)

        await self.start()
        try:
            for job in job_list:
                await self.submit(job)
            await self.join()
        finally:
            await self.shutdown(cancel_pending=True)
        return job_list

    async def join(self) -> None:
        """Wait until all submitted and retried jobs have completed."""
        if self.job_store is not None:
            while True:
                current = await asyncio.gather(
                    *(asyncio.to_thread(self.job_store.get, job_id) for job_id in tuple(self._jobs))
                )
                for job in current:
                    if job is not None:
                        self._jobs[job.id] = job
                if all(job is None or job.state.is_terminal for job in current):
                    return
                await asyncio.sleep(self.config.worker_poll_interval_seconds)
        while True:
            await self._queue.join()
            pending_retries = tuple(self._retry_tasks)
            if not pending_retries:
                return
            await asyncio.gather(*pending_retries)

    async def cancel_job(self, job_id: str) -> bool:
        """Cancel a queued or running job. Return false for unknown or finished jobs."""
        job = self._jobs.get(job_id)
        if self.job_store is not None:
            cancelled = await asyncio.to_thread(self.job_store.cancel, job_id)
            if not cancelled:
                return False
            if job is not None and not job.state.is_terminal:
                job.state = JobState.CANCELLED
                self.monitoring.record("job.cancelled", job=job, message="Job cancellation requested")
            provider_task = self._provider_tasks.get(job_id)
            if provider_task is not None:
                provider_task.cancel()
            await self.resource_manager.notify_waiters()
            return True
        if job is None or job.state.is_terminal:
            return False

        job.transition_to(JobState.CANCELLED)
        self.monitoring.record("job.cancelled", job=job, message="Job cancelled")
        provider_task = self._provider_tasks.get(job_id)
        if provider_task is not None:
            provider_task.cancel()
        await self.resource_manager.notify_waiters()
        return True

    async def shutdown(self, *, cancel_pending: bool = False) -> None:
        """Drain or cancel outstanding work, then stop all workers."""
        if self._closed:
            return
        self._closed = True
        self._persistent_stop.set()
        if not self._started:
            return

        if cancel_pending:
            if self.job_store is not None:
                await asyncio.gather(
                    *(asyncio.to_thread(self.job_store.cancel, job.id) for job in self._jobs.values() if not job.state.is_terminal)
                )
            for job in tuple(self._jobs.values()):
                if not job.state.is_terminal:
                    job.transition_to(JobState.CANCELLED)
            for task in tuple(self._provider_tasks.values()):
                task.cancel()

        if self._health_task is not None:
            self._health_task.cancel()
            await asyncio.gather(self._health_task, return_exceptions=True)
            self._health_task = None
        if self._scheduler_task is not None:
            self._scheduler_task.cancel()
            await asyncio.gather(self._scheduler_task, return_exceptions=True)
            self._scheduler_task = None
        await self.resource_manager.notify_waiters()
        if self.job_store is not None:
            await asyncio.gather(*self._workers, return_exceptions=True)
            self._workers.clear()
            return
        await self._queue.join()
        for _ in self._workers:
            await self._queue.put((0, next(self._sequence), self._STOP))
        await asyncio.gather(*self._workers)
        self._workers.clear()

    async def refresh_health(self) -> None:
        """Check each registered provider and update agent scheduling health."""
        agents = self.registry.list()

        semaphore = asyncio.Semaphore(self.config.max_concurrency)

        async def bounded_check(agent: Agent) -> bool:
            async with semaphore:
                return await self._check_agent_health(agent)

        checks = await asyncio.gather(
            *(bounded_check(agent) for agent in agents),
            return_exceptions=True,
        )
        for agent, healthy in zip(agents, checks):
            previous = self.resource_manager.snapshot(agent).healthy
            await self.resource_manager.set_health(agent.id, healthy is True)
            if previous != (healthy is True):
                status = "healthy" if healthy is True else "unhealthy"
                self.monitoring.record(
                    f"agent.{status}",
                    agent_id=agent.id,
                    message=f"Agent health check reports {status}",
                )

    async def set_agent_capacity(self, agent_id: str, capacity: int) -> None:
        """Change an agent's effective concurrency while the engine is running."""
        self.registry.get(agent_id)
        await self.resource_manager.set_capacity(agent_id, capacity)
        self.monitoring.record(
            "agent.capacity_changed",
            agent_id=agent_id,
            message=f"Effective concurrency capacity set to {capacity}",
            details={"max_concurrency": capacity},
        )

    async def set_agent_available(self, agent_id: str, available: bool) -> None:
        """Pause or resume an agent without removing its registration."""
        self.registry.get(agent_id)
        await self.resource_manager.set_available(agent_id, available)
        status = "resumed" if available else "paused"
        self.monitoring.record(
            f"agent.{status}",
            agent_id=agent_id,
            message=f"Agent scheduling {status}",
            details={"available": available},
        )

    def resource_snapshot(self, agent_id: str) -> ResourceSnapshot:
        """Return current resource usage and health for an agent."""
        return self.resource_manager.snapshot(self.registry.get(agent_id))

    def snapshot(self) -> EngineSnapshot:
        """Return process-scoped telemetry for dashboards and frontend adapters."""
        return self.monitoring.snapshot(
            tuple(self.registry.list()),
            self.resource_manager,
            scheduler=type(self.scheduler).__name__,
            worker_count=sum(not worker.done() for worker in self._workers),
            worker_limit=self.config.max_concurrency,
            queue_depth=self._queue.qsize(),
            error_redactor=self._redact_sensitive,
        )

    async def watch_dashboard(
        self, *, refresh_interval: float = 0.5, stream=None, stop_event: asyncio.Event | None = None
    ) -> None:
        """Run the built-in terminal dashboard until cancelled or stopped."""
        await watch_engine(
            self,
            refresh_interval=refresh_interval,
            stream=stream,
            stop_event=stop_event,
        )

    def get_job(self, job_id: str) -> Job:
        """Return a submitted job by identifier."""
        if self.job_store is not None:
            job = self.job_store.get(job_id)
            if job is None:
                raise KeyError(f"unknown job: {job_id}") from None
            self._jobs[job_id] = job
            return job
        try:
            return self._jobs[job_id]
        except KeyError:
            raise KeyError(f"unknown job: {job_id}") from None

    def list_jobs(self) -> tuple[Job, ...]:
        """Return submitted jobs in submission order."""
        if self.job_store is not None:
            jobs = self.job_store.list()
            self._jobs.update((job.id, job) for job in jobs)
            return jobs
        return tuple(self._jobs.values())

    async def _persistent_worker(self, index: int) -> None:
        owner = f"{self.worker_id}:{index}"
        while not self._persistent_stop.is_set():
            claim = await asyncio.to_thread(
                self.job_store.claim,
                owner,
                self.config.worker_lease_seconds,
                self.config.scheduler_strategy,
            )
            if claim is None:
                try:
                    await asyncio.wait_for(
                        self._persistent_stop.wait(),
                        timeout=self.config.worker_poll_interval_seconds,
                    )
                except asyncio.TimeoutError:
                    pass
                continue
            claimed, token = claim
            job = self._jobs.get(claimed.id, claimed)
            if job is not claimed:
                _copy_job(claimed, job)
            self._jobs[job.id] = job
            self._job_leases[job.id] = (owner, token)
            heartbeat = asyncio.create_task(
                self._heartbeat(job.id, owner, token),
                name=f"agentswarm-lease-{job.id}",
            )
            self._lease_heartbeats[job.id] = heartbeat
            try:
                latest = await asyncio.to_thread(self.job_store.get, job.id)
                if latest is None or latest.state.is_terminal:
                    if latest is not None:
                        _copy_job(latest, job)
                    continue
                if job.state is JobState.RETRYING:
                    job.transition_to(JobState.QUEUED)
                if job.state is JobState.QUEUED:
                    try:
                        await self._execute(job)
                    except NoEligibleAgentError as error:
                        if job.state is JobState.QUEUED:
                            job.transition_to(JobState.FAILED, error=str(error))
                    except Exception as error:
                        if job.state in {JobState.QUEUED, JobState.RUNNING}:
                            job.transition_to(JobState.FAILED, error=f"{type(error).__name__}: {error}")
                    if job.state is JobState.FAILED:
                        await self._persist_job(job)
                    self._record_terminal(job)
            except asyncio.CancelledError:
                raise
            finally:
                heartbeat.cancel()
                await asyncio.gather(heartbeat, return_exceptions=True)
                self._lease_heartbeats.pop(job.id, None)
                self._job_leases.pop(job.id, None)

    async def _heartbeat(self, job_id: str, owner: str, token: str) -> None:
        interval = max(0.1, self.config.worker_lease_seconds / 3)
        while True:
            await asyncio.sleep(interval)
            alive = await asyncio.to_thread(
                self.job_store.heartbeat,
                job_id,
                owner,
                token,
                self.config.worker_lease_seconds,
            )
            if not alive:
                provider_task = self._provider_tasks.get(job_id)
                if provider_task is not None and not provider_task.done():
                    provider_task.cancel()
                return

    async def _persist_job(self, job: Job, *, available_at: float = 0.0) -> bool:
        if self.job_store is None:
            return True
        lease = self._job_leases.get(job.id)
        if lease is None:
            return False
        return await asyncio.to_thread(
            self.job_store.save, job, lease[0], lease[1], available_at
        )

    async def _enqueue(self, job: Job) -> None:
        sequence = next(self._sequence)
        now = asyncio.get_running_loop().time()
        self._enqueued_at[job.id] = now
        self._queue_sequences[job.id] = sequence
        primary, secondary = self.scheduler.queue_key_at(job, sequence, now, now)
        await self._queue.put((primary, secondary, job))

    async def _worker(self) -> None:
        while True:
            _, _, item = await self._queue.get()
            try:
                if item is self._STOP:
                    return
                job = item
                self._enqueued_at.pop(job.id, None)
                self._queue_sequences.pop(job.id, None)
                if job.state is not JobState.QUEUED:
                    continue
                try:
                    await self._execute(job)
                except NoEligibleAgentError as error:
                    if job.state is JobState.QUEUED:
                        job.transition_to(JobState.FAILED, error=str(error))
                except Exception as error:
                    if job.state in {JobState.QUEUED, JobState.RUNNING}:
                        job.transition_to(
                            JobState.FAILED,
                            error=f"{type(error).__name__}: {error}",
                        )
                if self.job_store is not None and job.state.is_terminal:
                    await self._persist_job(job)
                self._record_terminal(job)
                if job.state.is_terminal:
                    self._attempted_agents.pop(job.id, None)
            finally:
                self._queue.task_done()

    async def _execute(self, job: Job) -> None:
        reservation = await self._acquire_agent(job)
        if reservation is None or job.state is JobState.CANCELLED:
            return
        agent, lease = reservation

        job.assigned_agent_id = agent.id
        self._attempted_agents.setdefault(job.id, set()).add(agent.id)
        job.transition_to(JobState.RUNNING)
        persisted = await self._persist_job(job)
        if not persisted:
            # A durable worker whose lease was lost must not start a provider call.
            job.transition_to(JobState.CANCELLED)
            await self.resource_manager.release(lease, None, account_usage=False)
            return
        self.monitoring.record(
            "job.started", job=job, agent_id=agent.id, message="Provider execution started"
        )
        result: ProviderResult | None = None
        attempt_started = perf_counter()
        succeeded = False
        cancelled = False
        task = asyncio.create_task(
            self._call_provider(job, agent), name=f"agentswarm-job-{job.id}"
        )
        self._provider_tasks[job.id] = task
        try:
            result = await task
            if not isinstance(result, ProviderResult):
                raise TypeError("provider execute() must return ProviderResult")
            if job.state is JobState.RUNNING:
                job.transition_to(JobState.SUCCEEDED, result=result)
                succeeded = True
                await self._persist_job(job)
        except asyncio.CancelledError:
            cancelled = True
            if job.state is JobState.RUNNING:
                job.transition_to(JobState.CANCELLED)
        except Exception as error:
            message = f"{type(error).__name__}: {error}"
            if job.state is JobState.RUNNING and job.can_retry:
                job.transition_to(JobState.RETRYING, error=message)
                job.assigned_agent_id = None
                job.transition_to(JobState.QUEUED)
                self.monitoring.record(
                    "job.retry_scheduled",
                    job=job,
                    agent_id=agent.id,
                    message="Provider attempt failed; retry scheduled",
                    details={"attempt": job.attempt_count, "error_type": type(error).__name__},
                )
                if self.job_store is None:
                    retry_task = asyncio.create_task(
                        self._retry_after_delay(job),
                        name=f"agentswarm-retry-{job.id}",
                    )
                    self._retry_tasks.add(retry_task)
                    retry_task.add_done_callback(self._retry_tasks.discard)
                else:
                    delay = self.retry_policy.delay(job.attempt_count)
                    import time
                    await self._persist_job(job, available_at=time.time() + delay)
            elif job.state is JobState.RUNNING:
                job.transition_to(JobState.FAILED, error=message)
                await self._persist_job(job)
        finally:
            self._provider_tasks.pop(job.id, None)
            if not cancelled:
                latency = perf_counter() - attempt_started
                self._record_agent_attempt(agent.id, latency, succeeded)
                self.monitoring.record_execution(agent.id, latency, succeeded)
            breaker = self._circuit_breakers.get(agent.id)
            if breaker is not None:
                if succeeded:
                    breaker.record_success()
                elif cancelled:
                    breaker.release_probe()
                else:
                    breaker.record_failure()
            await self.resource_manager.release(lease, result)

    async def _retry_after_delay(self, job: Job) -> None:
        await asyncio.sleep(self.retry_policy.delay(job.attempt_count))
        await self._enqueue(job)

    async def _call_provider(self, job: Job, agent: Agent) -> ProviderResult:
        provider = self.providers[agent.provider]
        if job.timeout_seconds is None:
            return await provider.execute(job, agent)
        return await asyncio.wait_for(
            provider.execute(job, agent), timeout=job.timeout_seconds
        )

    async def _acquire_agent(self, job: Job) -> tuple[Agent, ResourceLease] | None:
        candidates = tuple(
            agent
            for agent in self.registry.list()
            if agent.provider in self.providers
            and job.requirements.issubset(agent.capabilities)
        )
        if not candidates:
            raise NoEligibleAgentError(
                f"no registered provider can satisfy job {job.id} requirements"
            )
        attempted = self._attempted_agents.get(job.id, set())

        def choose_agent(
            current_job: Job,
            available: tuple[Agent, ...],
            active: Mapping[str, int],
        ) -> Agent:
            fallback_agents = tuple(agent for agent in available if agent.id not in attempted)
            choices = fallback_agents or available
            while choices:
                selected = self.scheduler.select_agent_with_metrics(
                    current_job, choices, active, self._agent_performance
                )
                breaker = self._circuit_breakers.setdefault(
                    selected.id,
                    CircuitBreaker(
                        self.config.circuit_breaker_failure_threshold,
                        self.config.circuit_breaker_reset_seconds,
                    ),
                )
                if breaker.try_acquire():
                    explanation = self.scheduler.explain_selection(
                        current_job, choices, active, selected
                    )
                    self.monitoring.record_decision(
                        job=current_job,
                        scheduler=type(self.scheduler).__name__,
                        selected_agent_id=selected.id,
                        eligible_agent_ids=tuple(agent.id for agent in choices),
                        explanation=explanation,
                        signals={
                            "active_jobs": active.get(selected.id, 0),
                            "max_concurrency": selected.max_concurrency,
                            "weight": selected.weight,
                            "cost_per_1k_tokens": selected.cost_per_1k_tokens,
                            "estimated_tokens": current_job.estimated_tokens,
                        },
                    )
                    return selected
                choices = tuple(agent for agent in choices if agent.id != selected.id)
            raise NoEligibleAgentError(f"all eligible agent circuits are open for job {current_job.id}")

        return await self.resource_manager.acquire(job, candidates, choose_agent)

    def _record_agent_attempt(self, agent_id: str, latency: float, succeeded: bool) -> None:
        previous = self._agent_performance.get(agent_id, AgentPerformance())
        attempts = previous.attempts + 1
        average_latency = (
            previous.average_latency_seconds * previous.attempts + latency
        ) / attempts
        self._agent_performance[agent_id] = AgentPerformance(
            attempts=attempts,
            successes=previous.successes + int(succeeded),
            average_latency_seconds=average_latency,
        )

    def _record_terminal(self, job: Job) -> None:
        if job.state is JobState.SUCCEEDED:
            self.monitoring.record("job.succeeded", job=job, message="Job completed successfully")
        elif job.state is JobState.FAILED:
            self.monitoring.record(
                "job.failed",
                job=job,
                message=self._redact_sensitive(job.error or "Job failed"),
            )
        elif job.state is JobState.CANCELLED:
            self.monitoring.record("job.cancelled", job=job, message="Job cancelled")

    def _redact_sensitive(self, value: str) -> str:
        redacted = value
        for agent in self.registry.list():
            for secret in agent.credentials.values():
                if secret:
                    redacted = redacted.replace(secret, "[REDACTED]")
        return redacted

    async def _check_agent_health(self, agent: Agent) -> bool:
        provider = self.providers.get(agent.provider)
        if provider is None:
            return False
        try:
            return bool(await provider.health_check(agent))
        except Exception:
            return False

    async def _health_loop(self) -> None:
        while True:
            await asyncio.sleep(self.config.health_check_interval_seconds)
            await self.refresh_health()

    async def _scheduler_loop(self) -> None:
        while True:
            await asyncio.sleep(self.config.scheduler_refresh_interval_seconds)
            now = asyncio.get_running_loop().time()

            def refreshed(item: tuple[int, int, Job | object]) -> tuple[int, int, Job | object]:
                primary, secondary, queued = item
                if queued is self._STOP:
                    return item
                job = queued
                enqueued_at = self._enqueued_at.get(job.id, now)
                sequence = self._queue_sequences.get(job.id, secondary)
                new_primary, new_secondary = self.scheduler.queue_key_at(
                    job, sequence, enqueued_at, now
                )
                return (new_primary, new_secondary, job)

            self._queue.reprioritize(refreshed)


def _copy_job(source: Job, target: Job) -> None:
    for name in (
        "payload", "id", "priority", "requirements", "deadline", "max_retries",
        "timeout_seconds", "estimated_tokens", "config", "state", "assigned_agent_id",
        "attempt_count", "result", "cost", "error", "created_at", "started_at",
        "finished_at", "idempotency_key",
    ):
        setattr(target, name, getattr(source, name))
