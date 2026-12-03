"""SQLite persistence: schema, engine factory (WAL + BEGIN IMMEDIATE) and sessions.

Every transaction is opened with ``BEGIN IMMEDIATE``. That takes SQLite's write lock
up front, so a read-then-write sequence (check the lease, then update the job) can
never be interleaved with another writer. Waiting writers queue on ``busy_timeout``
instead of failing with "database is locked", which makes claim/ack/nack safe even
with several workers or processes sharing one database file.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import JSON, Float, Index, Integer, String, Text, event
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[str] = mapped_column(String(32), primary_key=True)
    queue: Mapped[str] = mapped_column(String(100), nullable=False)
    job_type: Mapped[str] = mapped_column(String(100), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=5)
    status: Mapped[str] = mapped_column(String(10), nullable=False, default="pending")

    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False)
    available_at: Mapped[float] = mapped_column(Float, nullable=False)  # visible to claimers from here
    locked_until: Mapped[float | None] = mapped_column(Float)  # lease deadline while LEASED
    lease_token: Mapped[str | None] = mapped_column(String(64))  # proves ownership of the lease
    worker_id: Mapped[str | None] = mapped_column(String(200))

    idempotency_key: Mapped[str | None] = mapped_column(String(200))
    fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)  # sha256(job_type + payload)

    last_error: Mapped[str | None] = mapped_column(Text)
    dead_reason: Mapped[str | None] = mapped_column(String(20))
    last_duration_ms: Mapped[float | None] = mapped_column(Float)
    requeue_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    created_at: Mapped[float] = mapped_column(Float, nullable=False)
    updated_at: Mapped[float] = mapped_column(Float, nullable=False)
    completed_at: Mapped[float | None] = mapped_column(Float)
    dead_at: Mapped[float | None] = mapped_column(Float)

    __table_args__ = (
        # One job per (queue, key). NULL keys are exempt, so un-keyed jobs never collide.
        Index("uq_jobs_queue_idem", "queue", "idempotency_key", unique=True),
        # Serves the claim query: ready jobs of a queue, best priority first.
        Index("ix_jobs_claim", "queue", "status", "priority", "available_at"),
        Index("ix_jobs_dead", "status", "dead_at"),
    )


def make_engine(database_url: str) -> AsyncEngine:
    engine = create_async_engine(database_url)

    @event.listens_for(engine.sync_engine, "connect")
    def _on_connect(dbapi_conn: Any, _record: Any) -> None:
        # Take over transaction control from the driver so we can issue BEGIN IMMEDIATE.
        dbapi_conn.isolation_level = None
        cur = dbapi_conn.cursor()
        cur.execute("PRAGMA journal_mode=WAL")
        cur.execute("PRAGMA synchronous=NORMAL")
        cur.execute("PRAGMA busy_timeout=10000")
        cur.close()

    @event.listens_for(engine.sync_engine, "begin")
    def _on_begin(conn: Any) -> None:
        conn.exec_driver_sql("BEGIN IMMEDIATE")

    return engine


async def init_db(engine: AsyncEngine) -> None:
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


def make_sessionmaker(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)
