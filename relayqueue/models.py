"""Pydantic models shared by the engine, the worker pool and the REST API."""

from __future__ import annotations

import enum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class JobStatus(str, enum.Enum):
    PENDING = "pending"  # waiting to be claimed (possibly delayed by a backoff)
    LEASED = "leased"  # claimed by a worker; invisible until ``locked_until``
    DONE = "done"  # acknowledged
    DEAD = "dead"  # in the dead-letter queue


class Priority(enum.IntEnum):
    """Convenience levels. Any integer 0..10 is accepted; higher runs first."""

    LOW = 0
    NORMAL = 5
    HIGH = 10


class DeadReason(str, enum.Enum):
    MAX_ATTEMPTS = "max_attempts"  # handler kept failing
    LEASE_EXPIRED = "lease_expired"  # workers kept crashing / timing out
    REJECTED = "rejected"  # worker declared the failure permanent (no retry)


class EnqueueRequest(BaseModel):
    job_type: str = Field(min_length=1, max_length=100)
    payload: dict[str, Any] = Field(default_factory=dict)
    queue: str = Field(default="default", min_length=1, max_length=100,
                       pattern=r"^[A-Za-z0-9._:-]+$")
    priority: int = Field(default=Priority.NORMAL, ge=0, le=10)
    max_attempts: int | None = Field(default=None, ge=1, le=100)
    delay_seconds: float = Field(default=0.0, ge=0.0, le=7 * 24 * 3600)
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=200)


class JobRecord(BaseModel):
    """A job as stored. The lease token is deliberately not part of it."""

    model_config = ConfigDict(from_attributes=True)

    id: str
    queue: str
    job_type: str
    payload: dict[str, Any]
    priority: int
    status: JobStatus
    attempt_count: int
    max_attempts: int
    available_at: float
    locked_until: float | None
    worker_id: str | None
    idempotency_key: str | None
    last_error: str | None
    dead_reason: DeadReason | None
    last_duration_ms: float | None
    requeue_count: int
    created_at: float
    updated_at: float
    completed_at: float | None
    dead_at: float | None


class ClaimedJob(JobRecord):
    """A job handed to a worker, with the secret needed to ack/nack/extend it."""

    lease_token: str


class EnqueueResult(BaseModel):
    job: JobRecord
    created: bool  # False = an identical request (same idempotency key) already existed


class QueueStats(BaseModel):
    pending: int  # all PENDING jobs
    ready: int  # PENDING and claimable right now
    delayed: int  # PENDING but waiting (delay or backoff)
    leased: int  # currently held by a live lease
    expired_leases: int  # LEASED but past locked_until (recoverable on next claim)
    done: int
    dead: int
    total: int
    oldest_ready_age_seconds: float | None
