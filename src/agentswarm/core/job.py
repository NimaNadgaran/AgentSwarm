"""Job model and lifecycle handling."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping
from uuid import uuid4

from agentswarm.core.states import JOB_STATE_TRANSITIONS, JobState


@dataclass(slots=True)
class Job:
    """An independent unit of work submitted to AgentSwarm."""

    payload: Any
    id: str = field(default_factory=lambda: str(uuid4()))
    priority: int = 0
    requirements: frozenset[str] = field(default_factory=frozenset)
    deadline: datetime | None = None
    max_retries: int | None = None
    timeout_seconds: float | None = None
    estimated_tokens: int | None = None
    config: Mapping[str, Any] = field(default_factory=dict)
    state: JobState = JobState.PENDING
    assigned_agent_id: str | None = None
    attempt_count: int = 0
    result: Any = None
    cost: float = 0.0
    error: str | None = None
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    started_at: datetime | None = None
    finished_at: datetime | None = None
    idempotency_key: str | None = None

    def __post_init__(self) -> None:
        if not self.id.strip():
            raise ValueError("id must not be empty")
        if self.max_retries is not None and self.max_retries < 0:
            raise ValueError("max_retries must not be negative")
        if self.timeout_seconds is not None and self.timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be greater than 0")
        if self.estimated_tokens is not None and self.estimated_tokens < 0:
            raise ValueError("estimated_tokens must not be negative")
        if self.deadline is not None and self.deadline.tzinfo is None:
            raise ValueError("deadline must include a timezone")
        if self.idempotency_key is not None and not self.idempotency_key.strip():
            raise ValueError("idempotency_key must not be empty")
        self.requirements = frozenset(self.requirements)

    def transition_to(
        self,
        state: JobState,
        *,
        result: Any = None,
        error: str | None = None,
    ) -> None:
        """Move the job to a valid next state and update lifecycle data."""
        if state not in JOB_STATE_TRANSITIONS[self.state]:
            raise ValueError(f"invalid job transition: {self.state.value} -> {state.value}")
        if state is JobState.RETRYING and not self.can_retry:
            raise ValueError("job has no retry attempts remaining")

        now = datetime.now(timezone.utc)
        self.state = state
        if state is JobState.RUNNING:
            self.attempt_count += 1
            self.started_at = self.started_at or now
            self.error = None
        elif state is JobState.SUCCEEDED:
            self.result = result
            self.error = None
            self.finished_at = now
        elif state is JobState.FAILED:
            self.error = error
            self.finished_at = now
        elif state is JobState.CANCELLED:
            self.finished_at = now
        elif state is JobState.RETRYING:
            self.error = error

    @property
    def can_retry(self) -> bool:
        return (
            self.max_retries is not None
            and self.attempt_count <= self.max_retries
            and self.state is JobState.RUNNING
        )
