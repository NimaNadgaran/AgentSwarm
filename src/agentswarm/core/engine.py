"""Asynchronous job queue and execution engine."""

import asyncio
from itertools import count
from typing import Iterable, Mapping

from agentswarm.config import AgentSwarmConfig
from agentswarm.core.agent import Agent
from agentswarm.core.job import Job
from agentswarm.core.registry import AgentRegistry
from agentswarm.core.resources import ResourceLease, ResourceManager, ResourceSnapshot
from agentswarm.core.schedulers import BaseScheduler, create_scheduler
from agentswarm.core.states import JobState
from agentswarm.providers.base import BaseProvider, ProviderResult


class NoEligibleAgentError(RuntimeError):
    """Raised when no registered provider can satisfy a job."""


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
    ) -> None:
        self.registry = registry
        self.providers = dict(providers)
        self.config = config or AgentSwarmConfig()
        self.scheduler = scheduler or create_scheduler(self.config.scheduler_strategy)
        self.resource_manager = ResourceManager()
        self._queue: asyncio.PriorityQueue[tuple[int, int, Job | object]] = (
            asyncio.PriorityQueue()
        )
        self._sequence = count()
        self._jobs: dict[str, Job] = {}
        self._provider_tasks: dict[str, asyncio.Task[ProviderResult]] = {}
        self._workers: list[asyncio.Task[None]] = []
        self._health_task: asyncio.Task[None] | None = None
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
                asyncio.create_task(self._worker(), name=f"agentswarm-worker-{index}")
                for index in range(self.config.max_concurrency)
            ]
            self._health_task = asyncio.create_task(
                self._health_loop(), name="agentswarm-health-check"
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
        self._jobs[job.id] = job
        job.transition_to(JobState.QUEUED)
        await self._enqueue(job)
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
        await self._queue.join()

    async def cancel_job(self, job_id: str) -> bool:
        """Cancel a queued or running job. Return false for unknown or finished jobs."""
        job = self._jobs.get(job_id)
        if job is None or job.state.is_terminal:
            return False

        job.transition_to(JobState.CANCELLED)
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
        if not self._started:
            return

        if cancel_pending:
            for job in tuple(self._jobs.values()):
                if not job.state.is_terminal:
                    job.transition_to(JobState.CANCELLED)
            for task in tuple(self._provider_tasks.values()):
                task.cancel()

        if self._health_task is not None:
            self._health_task.cancel()
            await asyncio.gather(self._health_task, return_exceptions=True)
            self._health_task = None
        await self.resource_manager.notify_waiters()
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
            await self.resource_manager.set_health(agent.id, healthy is True)

    async def set_agent_capacity(self, agent_id: str, capacity: int) -> None:
        """Change an agent's effective concurrency while the engine is running."""
        self.registry.get(agent_id)
        await self.resource_manager.set_capacity(agent_id, capacity)

    async def set_agent_available(self, agent_id: str, available: bool) -> None:
        """Pause or resume an agent without removing its registration."""
        self.registry.get(agent_id)
        await self.resource_manager.set_available(agent_id, available)

    def resource_snapshot(self, agent_id: str) -> ResourceSnapshot:
        """Return current resource usage and health for an agent."""
        return self.resource_manager.snapshot(self.registry.get(agent_id))

    def get_job(self, job_id: str) -> Job:
        """Return a submitted job by identifier."""
        try:
            return self._jobs[job_id]
        except KeyError:
            raise KeyError(f"unknown job: {job_id}") from None

    def list_jobs(self) -> tuple[Job, ...]:
        """Return submitted jobs in submission order."""
        return tuple(self._jobs.values())

    async def _enqueue(self, job: Job) -> None:
        sequence = next(self._sequence)
        primary, secondary = self.scheduler.queue_key(job, sequence)
        await self._queue.put((primary, secondary, job))

    async def _worker(self) -> None:
        while True:
            _, _, item = await self._queue.get()
            try:
                if item is self._STOP:
                    return
                job = item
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
            finally:
                self._queue.task_done()

    async def _execute(self, job: Job) -> None:
        reservation = await self._acquire_agent(job)
        if reservation is None or job.state is JobState.CANCELLED:
            return
        agent, lease = reservation

        job.assigned_agent_id = agent.id
        job.transition_to(JobState.RUNNING)
        result: ProviderResult | None = None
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
        except asyncio.CancelledError:
            if job.state is JobState.RUNNING:
                job.transition_to(JobState.CANCELLED)
        except Exception as error:
            message = f"{type(error).__name__}: {error}"
            if job.state is JobState.RUNNING and job.can_retry:
                job.transition_to(JobState.RETRYING, error=message)
                job.assigned_agent_id = None
                job.transition_to(JobState.QUEUED)
                await self._enqueue(job)
            elif job.state is JobState.RUNNING:
                job.transition_to(JobState.FAILED, error=message)
        finally:
            self._provider_tasks.pop(job.id, None)
            await self.resource_manager.release(lease, result)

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
        return await self.resource_manager.acquire(
            job, candidates, self.scheduler.select_agent
        )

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
