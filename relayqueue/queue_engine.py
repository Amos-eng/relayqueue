"""The queue engine: transactional leases, deduplication, backoff retries and the DLQ.

Job life cycle::

    enqueue ──> PENDING ──claim──> LEASED ──ack──────────────> DONE
                  ^  ^               │
                  │  └──nack/expiry──┤  (attempts left: wait out the backoff)
                  │                  │
          requeue │                  └──nack/expiry, attempts exhausted──> DEAD (the DLQ)
                  └───────────────────────────────────────────────────────────┘

Guarantees (at-least-once delivery):

* **Atomic claim.** One ``UPDATE ... RETURNING`` marks jobs leased and returns them, so
  two workers can never receive the same job.
* **Visibility timeout.** A claimed job is invisible until ``locked_until``. If the worker
  crashes, the lease expires and the next claim picks the job up again.
* **Lease tokens.** Each claim mints a random token. ``ack``/``nack``/``extend_lease`` must
  present it, so a worker that lost its lease (and whose job was handed to someone else)
  cannot acknowledge it and clobber the new owner's work.
* **Poison-job protection.** ``attempt_count`` increases on every claim, including claims
  after a crash, so a job that kills its workers still ends up in the DLQ.
* **Idempotent enqueue.** The same ``(queue, idempotency_key)`` returns the original job;
  reusing a key with a different job type/payload is a conflict.

Time is injected (``clock``) so tests can move it forward instead of sleeping.
"""

from __future__ import annotations

import hashlib
import json
import random
import time
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from sqlalchemy import and_, case, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.sql.elements import ColumnElement

from relayqueue.db import Job
from relayqueue.models import (
    ClaimedJob,
    DeadReason,
    EnqueueRequest,
    EnqueueResult,
    JobRecord,
    JobStatus,
    QueueStats,
)

MAX_ERROR_CHARS = 2000


# --------------------------------------------------------------------------- #
# Errors
# --------------------------------------------------------------------------- #
class QueueError(Exception):
    """Base class for engine errors."""


class JobNotFound(QueueError):
    pass


class LeaseLost(QueueError):
    """The job is not leased, or the caller's lease token is stale."""


class IdempotencyConflict(QueueError):
    """An idempotency key was reused for a different job type or payload."""


class InvalidState(QueueError):
    """The operation does not apply to the job's current status."""


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class EngineConfig:
    visibility_timeout: float = 30.0  # seconds a lease lasts unless extended
    default_max_attempts: int = 5
    backoff_base: float = 2.0  # delay after the 1st failure
    backoff_factor: float = 2.0  # multiplier per further failure
    backoff_max: float = 300.0  # cap on any single delay
    jitter: float = 0.0  # 0.25 = randomise each delay by +/-25% (avoids retry storms)

    def __post_init__(self) -> None:
        if self.visibility_timeout <= 0 or self.default_max_attempts < 1:
            raise ValueError("visibility_timeout must be > 0 and default_max_attempts >= 1")
        if self.backoff_base < 0 or self.backoff_factor < 1 or self.backoff_max < 0:
            raise ValueError("invalid backoff settings")
        if not 0 <= self.jitter <= 1:
            raise ValueError("jitter must be between 0 and 1")


def _fingerprint(job_type: str, payload: dict[str, object]) -> str:
    canonical = json.dumps([job_type, payload], sort_keys=True, separators=(",", ":"),
                           ensure_ascii=False, default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------- #
# Engine
# --------------------------------------------------------------------------- #
class QueueEngine:
    def __init__(self, sessionmaker: async_sessionmaker[AsyncSession],
                 config: EngineConfig | None = None,
                 clock: Callable[[], float] = time.time,
                 rng: random.Random | None = None) -> None:
        self._sm = sessionmaker
        self.config = config or EngineConfig()
        self._clock = clock
        self._rng = rng or random.Random()

    # ---- retry policy ------------------------------------------------------ #
    def backoff_delay(self, attempt: int) -> float:
        """Seconds to wait after the ``attempt``-th failed attempt (1-based)."""
        c = self.config
        delay = min(c.backoff_max, c.backoff_base * c.backoff_factor ** max(attempt - 1, 0))
        if c.jitter:
            delay *= 1 + self._rng.uniform(-c.jitter, c.jitter)
        return max(delay, 0.0)

    # ---- producers ---------------------------------------------------------- #
    async def enqueue(self, req: EnqueueRequest) -> EnqueueResult:
        now = self._clock()
        fingerprint = _fingerprint(req.job_type, req.payload)
        async with self._sm() as session, session.begin():
            if req.idempotency_key is not None:
                existing = await session.scalar(select(Job).where(
                    Job.queue == req.queue, Job.idempotency_key == req.idempotency_key))
                if existing is not None:
                    if existing.fingerprint != fingerprint:
                        raise IdempotencyConflict(
                            f"idempotency key '{req.idempotency_key}' was already used "
                            "with a different job type or payload")
                    return EnqueueResult(job=JobRecord.model_validate(existing), created=False)
            job = Job(
                id=uuid.uuid4().hex, queue=req.queue, job_type=req.job_type,
                payload=req.payload, priority=req.priority, status=JobStatus.PENDING.value,
                attempt_count=0,
                max_attempts=req.max_attempts or self.config.default_max_attempts,
                available_at=now + req.delay_seconds, idempotency_key=req.idempotency_key,
                fingerprint=fingerprint, requeue_count=0, created_at=now, updated_at=now)
            session.add(job)
            await session.flush()
            return EnqueueResult(job=JobRecord.model_validate(job), created=True)

    # ---- consumers ---------------------------------------------------------- #
    async def claim_batch(self, limit: int, worker_id: str, *, queue: str = "default",
                          visibility_timeout: float | None = None,
                          job_types: Sequence[str] | None = None) -> list[ClaimedJob]:
        """Atomically lease up to ``limit`` ready jobs: best priority first, then oldest."""
        if limit < 1:
            raise ValueError("limit must be >= 1")
        timeout = visibility_timeout or self.config.visibility_timeout
        now = self._clock()
        async with self._sm() as session, session.begin():
            # 1. A lease expired and no attempts remain: the job is poison, send it to the DLQ.
            await session.execute(
                update(Job)
                .where(Job.queue == queue, Job.status == JobStatus.LEASED.value,
                       Job.locked_until <= now, Job.attempt_count >= Job.max_attempts)
                .values(status=JobStatus.DEAD.value, dead_reason=DeadReason.LEASE_EXPIRED.value,
                        last_error="visibility timeout expired on the final attempt "
                                   "(worker crashed or exceeded its lease)",
                        dead_at=now, locked_until=None, lease_token=None, worker_id=None,
                        updated_at=now)
                .execution_options(synchronize_session=False))

            # 2. Lease the best ready jobs in one atomic statement.
            ready: ColumnElement[bool] = and_(
                Job.queue == queue,
                or_(and_(Job.status == JobStatus.PENDING.value, Job.available_at <= now),
                    and_(Job.status == JobStatus.LEASED.value, Job.locked_until <= now)))
            if job_types:
                ready = and_(ready, Job.job_type.in_(list(job_types)))
            picked = (select(Job.id).where(ready)
                      .order_by(Job.priority.desc(), Job.available_at.asc(),
                                Job.created_at.asc(), Job.id.asc())
                      .limit(limit))
            result = await session.execute(
                update(Job).where(Job.id.in_(picked))
                .values(status=JobStatus.LEASED.value, attempt_count=Job.attempt_count + 1,
                        locked_until=now + timeout,
                        lease_token=func.lower(func.hex(func.randomblob(16))),  # unique per row
                        worker_id=worker_id, updated_at=now)
                .returning(Job)
                .execution_options(synchronize_session=False))
            rows = list(result.scalars().all())
            rows.sort(key=lambda j: (-j.priority, j.available_at, j.created_at, j.id))
            return [ClaimedJob.model_validate(r, from_attributes=True) for r in rows]

    async def ack(self, job_id: str, lease_token: str, *,
                  duration_ms: float | None = None) -> JobRecord:
        """Mark a leased job done. Allowed after the lease expired as long as nobody re-claimed it."""
        now = self._clock()
        async with self._sm() as session, session.begin():
            job = await self._owned(session, job_id, lease_token)
            job.status = JobStatus.DONE.value
            job.completed_at, job.updated_at = now, now
            job.locked_until = job.lease_token = None
            job.last_duration_ms = duration_ms
            return JobRecord.model_validate(job)

    async def nack(self, job_id: str, lease_token: str, error: str, *, retry: bool = True,
                   retry_after: float | None = None,
                   duration_ms: float | None = None) -> JobRecord:
        """Report a failed attempt.

        Retries after an exponential backoff (or ``retry_after`` seconds) while attempts
        remain; otherwise the job moves to the DLQ. ``retry=False`` dead-letters it at once.
        """
        now = self._clock()
        async with self._sm() as session, session.begin():
            job = await self._owned(session, job_id, lease_token)
            job.last_error = error[:MAX_ERROR_CHARS]
            job.last_duration_ms = duration_ms
            job.updated_at = now
            job.locked_until = job.lease_token = job.worker_id = None
            if not retry:
                self._bury(job, DeadReason.REJECTED, now)
            elif job.attempt_count >= job.max_attempts:
                self._bury(job, DeadReason.MAX_ATTEMPTS, now)
            else:
                delay = retry_after if retry_after is not None else self.backoff_delay(job.attempt_count)
                job.status = JobStatus.PENDING.value
                job.available_at = now + max(delay, 0.0)
            return JobRecord.model_validate(job)

    async def extend_lease(self, job_id: str, lease_token: str,
                           seconds: float | None = None) -> JobRecord:
        """Heartbeat for long-running handlers: push ``locked_until`` out from now."""
        now = self._clock()
        async with self._sm() as session, session.begin():
            job = await self._owned(session, job_id, lease_token)
            job.locked_until = now + (seconds or self.config.visibility_timeout)
            job.updated_at = now
            return JobRecord.model_validate(job)

    # ---- dead-letter queue ---------------------------------------------------- #
    async def list_dlq(self, *, queue: str | None = None, limit: int = 50,
                       offset: int = 0) -> list[JobRecord]:
        stmt = select(Job).where(Job.status == JobStatus.DEAD.value)
        if queue is not None:
            stmt = stmt.where(Job.queue == queue)
        stmt = stmt.order_by(Job.dead_at.desc(), Job.id).limit(limit).offset(offset)
        async with self._sm() as session, session.begin():
            return [JobRecord.model_validate(j) for j in (await session.scalars(stmt)).all()]

    async def requeue(self, job_id: str, *, reset_attempts: bool = True) -> JobRecord:
        """Replay a dead job. Its last error is kept for context; ``requeue_count`` records the replay."""
        now = self._clock()
        async with self._sm() as session, session.begin():
            job = await session.get(Job, job_id)
            if job is None:
                raise JobNotFound(job_id)
            if job.status != JobStatus.DEAD.value:
                raise InvalidState(f"job {job_id} is {job.status}, only dead jobs can be requeued")
            job.status = JobStatus.PENDING.value
            job.available_at, job.updated_at = now, now
            job.dead_at = job.dead_reason = None
            job.requeue_count += 1
            if reset_attempts:
                job.attempt_count = 0
            elif job.attempt_count >= job.max_attempts:
                job.max_attempts = job.attempt_count + 1  # always leave room for one more try
            return JobRecord.model_validate(job)

    # ---- inspection ------------------------------------------------------------ #
    async def get(self, job_id: str) -> JobRecord:
        async with self._sm() as session, session.begin():
            job = await session.get(Job, job_id)
            if job is None:
                raise JobNotFound(job_id)
            return JobRecord.model_validate(job)

    async def stats(self, queue: str | None = None) -> QueueStats:
        now = self._clock()

        def count(cond: ColumnElement[bool]) -> ColumnElement[int]:
            return func.coalesce(func.sum(case((cond, 1), else_=0)), 0)

        pending = Job.status == JobStatus.PENDING.value
        leased = Job.status == JobStatus.LEASED.value
        stmt = select(
            func.count(),
            count(pending),
            count(and_(pending, Job.available_at <= now)),
            count(and_(pending, Job.available_at > now)),
            count(and_(leased, Job.locked_until > now)),
            count(and_(leased, Job.locked_until <= now)),
            count(Job.status == JobStatus.DONE.value),
            count(Job.status == JobStatus.DEAD.value),
            func.min(case((and_(pending, Job.available_at <= now), Job.available_at))),
        )
        if queue is not None:
            stmt = stmt.where(Job.queue == queue)
        async with self._sm() as session, session.begin():
            total, n_pending, ready, delayed, live, expired, done, dead, oldest = (
                await session.execute(stmt)).one()
        return QueueStats(
            pending=n_pending, ready=ready, delayed=delayed, leased=live,
            expired_leases=expired, done=done, dead=dead, total=total,
            oldest_ready_age_seconds=None if oldest is None else max(now - oldest, 0.0))

    # ---- internals --------------------------------------------------------------- #
    @staticmethod
    async def _owned(session: AsyncSession, job_id: str, lease_token: str) -> Job:
        """Load a job and verify the caller still owns its lease."""
        job = await session.get(Job, job_id)
        if job is None:
            raise JobNotFound(job_id)
        if job.status != JobStatus.LEASED.value or job.lease_token != lease_token:
            raise LeaseLost(f"job {job_id}: lease is not held (status={job.status})")
        return job

    @staticmethod
    def _bury(job: Job, reason: DeadReason, now: float) -> None:
        job.status = JobStatus.DEAD.value
        job.dead_reason = reason.value
        job.dead_at = now
