"""Persistent job storage and atomic worker leases."""

from __future__ import annotations

import json
import re
import sqlite3
from contextlib import closing
from datetime import datetime
from os import PathLike
from typing import Any, Callable, Protocol

from agentswarm.core.job import Job
from agentswarm.core.states import JobState
from agentswarm.providers.base import ProviderResult


class JobStore(Protocol):
    """Storage contract required by durable execution workers."""

    def put(self, job: Job) -> Job: ...
    def claim(self, worker_id: str, lease_seconds: float, strategy: str) -> tuple[Job, str] | None: ...
    def save(self, job: Job, worker_id: str, lease_token: str, available_at: float = 0.0) -> bool: ...
    def heartbeat(self, job_id: str, worker_id: str, lease_token: str, lease_seconds: float) -> bool: ...
    def get(self, job_id: str) -> Job | None: ...
    def list(self) -> tuple[Job, ...]: ...
    def cancel(self, job_id: str) -> bool: ...


class SQLiteJobStore:
    """SQLite-backed queue with transactional claims and expiring worker leases.

    Use a local database file for durable single-host or multi-process workers.
    Use PostgresJobStore or another shared JobStore for multi-machine deployments.
    """

    def __init__(self, path: str | PathLike[str]) -> None:
        self.path = str(path)
        if self.path == ":memory:":
            raise ValueError("SQLiteJobStore requires a file path to share its database across connections")
        if self.path != ":memory:":
            from pathlib import Path
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout = 30000")
        return connection

    def _initialize(self) -> None:
        with closing(self._connect()) as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute(
                """CREATE TABLE IF NOT EXISTS jobs (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    id TEXT NOT NULL UNIQUE,
                    idempotency_key TEXT UNIQUE,
                    state TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 0,
                    deadline REAL,
                    available_at REAL NOT NULL DEFAULT 0,
                    lease_owner TEXT,
                    lease_token TEXT,
                    lease_expires REAL,
                    data TEXT NOT NULL
                )"""
            )
            connection.execute("CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(state, available_at, priority, deadline, sequence)")

    def put(self, job: Job) -> Job:
        data = _encode_job(job)
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT data FROM jobs WHERE id = ? OR (? IS NOT NULL AND idempotency_key = ?)",
                (job.id, job.idempotency_key, job.idempotency_key),
            ).fetchone()
            if row is not None:
                connection.commit()
                return _decode_job(row["data"])
            connection.execute(
                "INSERT INTO jobs(id, idempotency_key, state, priority, deadline, data) VALUES (?, ?, ?, ?, ?, ?)",
                (job.id, job.idempotency_key, job.state.value, job.priority,
                 job.deadline.timestamp() if job.deadline else None, data),
            )
            connection.commit()
        return job

    def claim(self, worker_id: str, lease_seconds: float, strategy: str) -> tuple[Job, str] | None:
        import time
        from uuid import uuid4
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be greater than 0")
        now = time.time()
        ordering = {
            "fifo": "sequence ASC",
            "priority": "priority DESC, sequence ASC",
            "deadline": "CASE WHEN deadline IS NULL THEN 1 ELSE 0 END, deadline ASC, sequence ASC",
        }.get(strategy, "sequence ASC")
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "UPDATE jobs SET state = CASE WHEN state IN (?, ?) THEN ? ELSE state END, "
                "lease_owner = NULL, lease_token = NULL, lease_expires = NULL "
                "WHERE lease_owner IS NOT NULL AND lease_expires <= ? "
                "AND state NOT IN (?, ?, ?)",
                (JobState.RUNNING.value, JobState.RETRYING.value, JobState.QUEUED.value,
                 now, JobState.SUCCEEDED.value, JobState.FAILED.value, JobState.CANCELLED.value),
            )
            row = connection.execute(
                f"SELECT id, data FROM jobs WHERE state IN (?, ?) AND available_at <= ? "
                f"AND lease_owner IS NULL ORDER BY {ordering} LIMIT 1",
                (JobState.QUEUED.value, JobState.RETRYING.value, now),
            ).fetchone()
            if row is None:
                connection.commit()
                return None
            token = str(uuid4())
            cursor = connection.execute(
                "UPDATE jobs SET lease_owner = ?, lease_token = ?, lease_expires = ? "
                "WHERE id = ? AND lease_owner IS NULL",
                (worker_id, token, now + lease_seconds, row["id"]),
            )
            if cursor.rowcount != 1:
                connection.rollback()
                return None
            connection.commit()
        job = _decode_job(row["data"])
        if job.state is JobState.RUNNING:
            if job.max_retries is not None and job.attempt_count > job.max_retries:
                job.transition_to(JobState.FAILED, error="worker lease expired and retry limit is exhausted")
            else:
                job.state = JobState.QUEUED
        elif job.state is JobState.RETRYING:
            job.transition_to(JobState.QUEUED)
        if job.state in {JobState.QUEUED, JobState.FAILED}:
            with closing(self._connect()) as connection:
                connection.execute(
                    "UPDATE jobs SET state = ?, data = ? WHERE id = ? AND lease_owner = ? AND lease_token = ?",
                    (job.state.value, _encode_job(job), job.id, worker_id, token),
                )
        return job, token

    def save(self, job: Job, worker_id: str, lease_token: str, available_at: float = 0.0) -> bool:
        import time
        release = job.state is not JobState.RUNNING
        with closing(self._connect()) as connection:
            cursor = connection.execute(
                "UPDATE jobs SET state = ?, data = ?, available_at = ?, "
                "priority = ?, deadline = ?, "
                "lease_owner = CASE WHEN ? THEN NULL ELSE lease_owner END, "
                "lease_token = CASE WHEN ? THEN NULL ELSE lease_token END, "
                "lease_expires = CASE WHEN ? THEN NULL ELSE lease_expires END "
                "WHERE id = ? AND lease_owner = ? AND lease_token = ? AND lease_expires > ?",
                (job.state.value, _encode_job(job), available_at, job.priority,
                 job.deadline.timestamp() if job.deadline else None, release, release, release,
                 job.id, worker_id, lease_token, time.time()),
            )
            return cursor.rowcount == 1

    def heartbeat(self, job_id: str, worker_id: str, lease_token: str, lease_seconds: float) -> bool:
        import time
        with closing(self._connect()) as connection:
            cursor = connection.execute(
                "UPDATE jobs SET lease_expires = ? WHERE id = ? AND lease_owner = ? AND lease_token = ?",
                (time.time() + lease_seconds, job_id, worker_id, lease_token),
            )
            return cursor.rowcount == 1

    def get(self, job_id: str) -> Job | None:
        with closing(self._connect()) as connection:
            row = connection.execute("SELECT data FROM jobs WHERE id = ?", (job_id,)).fetchone()
        return _decode_job(row["data"]) if row else None

    def list(self) -> tuple[Job, ...]:
        with closing(self._connect()) as connection:
            rows = connection.execute("SELECT data FROM jobs ORDER BY sequence").fetchall()
        return tuple(_decode_job(row["data"]) for row in rows)

    def cancel(self, job_id: str) -> bool:
        from datetime import datetime, timezone
        with closing(self._connect()) as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute("SELECT data, state FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if row is None or row["state"] in {JobState.SUCCEEDED.value, JobState.FAILED.value, JobState.CANCELLED.value}:
                connection.commit()
                return False
            job = _decode_job(row["data"])
            if job.state is JobState.RUNNING:
                job.state = JobState.CANCELLED
                job.finished_at = datetime.now(timezone.utc)
            elif job.state is JobState.RETRYING:
                job.transition_to(JobState.CANCELLED)
            else:
                job.transition_to(JobState.CANCELLED)
            connection.execute(
                "UPDATE jobs SET state = ?, data = ?, lease_owner = NULL, lease_token = NULL, lease_expires = NULL WHERE id = ?",
                (JobState.CANCELLED.value, _encode_job(job), job_id),
            )
            connection.commit()
            return True


class PostgresJobStore:
    """PostgreSQL-backed queue for workers on multiple machines.

    Pass a DB-API connection factory, such as ``psycopg.connect``. The adapter
    deliberately does not import a PostgreSQL driver, so it remains optional.
    """

    def __init__(self, connection_factory: Callable[[], Any], table_name: str = "agentswarm_jobs") -> None:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", table_name):
            raise ValueError("table_name must be a simple SQL identifier")
        self.connection_factory = connection_factory
        self.table_name = table_name
        connection = self.connection_factory()
        try:
            cursor = connection.cursor()
            cursor.execute(
                f"""CREATE TABLE IF NOT EXISTS {self.table_name} (
                    sequence BIGSERIAL PRIMARY KEY,
                    id TEXT NOT NULL UNIQUE,
                    idempotency_key TEXT UNIQUE,
                    state TEXT NOT NULL,
                    priority INTEGER NOT NULL,
                    deadline DOUBLE PRECISION,
                    available_at DOUBLE PRECISION NOT NULL DEFAULT 0,
                    lease_owner TEXT,
                    lease_token TEXT,
                    lease_expires DOUBLE PRECISION,
                    data JSONB NOT NULL
                )"""
            )
            cursor.execute(
                f"CREATE INDEX IF NOT EXISTS {table_name}_ready ON {table_name}(state, available_at, sequence)"
            )
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def put(self, job: Job) -> Job:
        connection = self.connection_factory()
        try:
            cursor = connection.cursor()
            cursor.execute(
                f"INSERT INTO {self.table_name}(id, idempotency_key, state, priority, deadline, data) "
                "VALUES (%s, %s, %s, %s, %s, %s::jsonb) ON CONFLICT DO NOTHING RETURNING data::text",
                (job.id, job.idempotency_key, job.state.value, job.priority,
                 job.deadline.timestamp() if job.deadline else None, _encode_job(job)),
            )
            inserted = cursor.fetchone()
            if inserted:
                connection.commit()
                return job
            cursor.execute(
                f"SELECT data::text FROM {self.table_name} WHERE id = %s OR "
                "(%s IS NOT NULL AND idempotency_key = %s) ORDER BY sequence LIMIT 1",
                (job.id, job.idempotency_key, job.idempotency_key),
            )
            row = cursor.fetchone()
            connection.commit()
            if row is None:
                raise RuntimeError("job insert conflicted but existing row could not be found")
            return _decode_job(row[0])
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def claim(self, worker_id: str, lease_seconds: float, strategy: str) -> tuple[Job, str] | None:
        import time
        from uuid import uuid4
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be greater than 0")
        ordering = {
            "fifo": "sequence ASC",
            "priority": "priority DESC, sequence ASC",
            "deadline": "CASE WHEN deadline IS NULL THEN 1 ELSE 0 END, deadline ASC, sequence ASC",
        }.get(strategy, "sequence ASC")
        now = time.time()
        connection = self.connection_factory()
        try:
            cursor = connection.cursor()
            cursor.execute(
                f"UPDATE {self.table_name} SET state = CASE WHEN state IN (%s, %s) THEN %s ELSE state END, "
                "lease_owner = NULL, lease_token = NULL, lease_expires = NULL "
                "WHERE lease_owner IS NOT NULL AND lease_expires <= %s AND state NOT IN (%s, %s, %s)",
                (JobState.RUNNING.value, JobState.RETRYING.value, JobState.QUEUED.value,
                 now, JobState.SUCCEEDED.value, JobState.FAILED.value, JobState.CANCELLED.value),
            )
            cursor.execute(
                f"SELECT id, data::text FROM {self.table_name} WHERE state IN (%s, %s) "
                f"AND available_at <= %s AND lease_owner IS NULL ORDER BY {ordering} "
                "LIMIT 1 FOR UPDATE SKIP LOCKED",
                (JobState.QUEUED.value, JobState.RETRYING.value, now),
            )
            row = cursor.fetchone()
            if row is None:
                connection.commit()
                return None
            token = str(uuid4())
            cursor.execute(
                f"UPDATE {self.table_name} SET lease_owner = %s, lease_token = %s, lease_expires = %s "
                "WHERE id = %s",
                (worker_id, token, now + lease_seconds, row[0]),
            )
            job = _decode_job(row[1])
            if job.state is JobState.RUNNING:
                if job.max_retries is not None and job.attempt_count > job.max_retries:
                    job.transition_to(JobState.FAILED, error="worker lease expired and retry limit is exhausted")
                else:
                    job.state = JobState.QUEUED
            elif job.state is JobState.RETRYING:
                job.transition_to(JobState.QUEUED)
            cursor.execute(
                f"UPDATE {self.table_name} SET state = %s, data = %s::jsonb WHERE id = %s",
                (job.state.value, _encode_job(job), job.id),
            )
            connection.commit()
            return job, token
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def save(self, job: Job, worker_id: str, lease_token: str, available_at: float = 0.0) -> bool:
        import time
        release = job.state is not JobState.RUNNING
        connection = self.connection_factory()
        try:
            cursor = connection.cursor()
            cursor.execute(
                f"UPDATE {self.table_name} SET state = %s, data = %s::jsonb, available_at = %s, "
                "priority = %s, deadline = %s, lease_owner = CASE WHEN %s THEN NULL ELSE lease_owner END, "
                "lease_token = CASE WHEN %s THEN NULL ELSE lease_token END, "
                "lease_expires = CASE WHEN %s THEN NULL ELSE lease_expires END "
                "WHERE id = %s AND lease_owner = %s AND lease_token = %s AND lease_expires > %s",
                (job.state.value, _encode_job(job), available_at, job.priority,
                 job.deadline.timestamp() if job.deadline else None,
                 release, release, release, job.id, worker_id, lease_token, time.time()),
            )
            saved = cursor.rowcount == 1
            connection.commit()
            return saved
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def heartbeat(self, job_id: str, worker_id: str, lease_token: str, lease_seconds: float) -> bool:
        import time
        connection = self.connection_factory()
        try:
            cursor = connection.cursor()
            cursor.execute(
                f"UPDATE {self.table_name} SET lease_expires = %s WHERE id = %s AND lease_owner = %s AND lease_token = %s",
                (time.time() + lease_seconds, job_id, worker_id, lease_token),
            )
            alive = cursor.rowcount == 1
            connection.commit()
            return alive
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def get(self, job_id: str) -> Job | None:
        connection = self.connection_factory()
        try:
            cursor = connection.cursor()
            cursor.execute(f"SELECT data::text FROM {self.table_name} WHERE id = %s", (job_id,))
            row = cursor.fetchone()
            return _decode_job(row[0]) if row else None
        finally:
            connection.close()

    def list(self) -> tuple[Job, ...]:
        connection = self.connection_factory()
        try:
            cursor = connection.cursor()
            cursor.execute(f"SELECT data::text FROM {self.table_name} ORDER BY sequence")
            return tuple(_decode_job(row[0]) for row in cursor.fetchall())
        finally:
            connection.close()

    def cancel(self, job_id: str) -> bool:
        from datetime import datetime, timezone
        connection = self.connection_factory()
        try:
            cursor = connection.cursor()
            cursor.execute("BEGIN")
            cursor.execute(f"SELECT data::text, state FROM {self.table_name} WHERE id = %s FOR UPDATE", (job_id,))
            row = cursor.fetchone()
            if row is None or row[1] in {JobState.SUCCEEDED.value, JobState.FAILED.value, JobState.CANCELLED.value}:
                connection.commit()
                return False
            job = _decode_job(row[0])
            if job.state is JobState.RUNNING:
                job.state = JobState.CANCELLED
                job.finished_at = datetime.now(timezone.utc)
            else:
                job.transition_to(JobState.CANCELLED)
            cursor.execute(
                f"UPDATE {self.table_name} SET state = %s, data = %s::jsonb, lease_owner = NULL, "
                "lease_token = NULL, lease_expires = NULL WHERE id = %s",
                (JobState.CANCELLED.value, _encode_job(job), job_id),
            )
            connection.commit()
            return True
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()


def _encode_job(job: Job) -> str:
    result = job.result
    if isinstance(result, ProviderResult):
        result = {"__provider_result__": True, "output": result.output,
                  "usage": dict(result.usage), "metadata": dict(result.metadata)}
    value: dict[str, Any] = {
        "payload": job.payload, "id": job.id, "priority": job.priority,
        "requirements": sorted(job.requirements), "deadline": _date(job.deadline),
        "max_retries": job.max_retries, "timeout_seconds": job.timeout_seconds,
        "estimated_tokens": job.estimated_tokens, "config": dict(job.config),
        "state": job.state.value, "assigned_agent_id": job.assigned_agent_id,
        "attempt_count": job.attempt_count, "result": result, "cost": job.cost,
        "error": job.error, "created_at": _date(job.created_at),
        "started_at": _date(job.started_at), "finished_at": _date(job.finished_at),
        "idempotency_key": job.idempotency_key,
    }
    try:
        return json.dumps(value)
    except (TypeError, ValueError) as error:
        raise ValueError("persistent jobs require JSON-serializable payload, config, and results") from error


def _decode_job(data: str) -> Job:
    value = json.loads(data)
    result = value.get("result")
    if isinstance(result, dict) and result.pop("__provider_result__", False):
        result = ProviderResult(result.get("output"), result.get("usage", {}), result.get("metadata", {}))
    return Job(
        payload=value["payload"], id=value["id"], priority=value["priority"],
        requirements=frozenset(value["requirements"]), deadline=_parse_date(value.get("deadline")),
        max_retries=value.get("max_retries"), timeout_seconds=value.get("timeout_seconds"),
        estimated_tokens=value.get("estimated_tokens"), config=value.get("config", {}),
        state=JobState(value["state"]), assigned_agent_id=value.get("assigned_agent_id"),
        attempt_count=value.get("attempt_count", 0), result=result, cost=value.get("cost", 0.0),
        error=value.get("error"), created_at=_parse_date(value["created_at"]),
        started_at=_parse_date(value.get("started_at")), finished_at=_parse_date(value.get("finished_at")),
        idempotency_key=value.get("idempotency_key"),
    )


def _date(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _parse_date(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None
