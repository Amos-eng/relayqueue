# RelayQueue

A reliable job queue with leases, idempotent enqueue, exponential-backoff retries and a
dead-letter queue. Pure Python: FastAPI, Pydantic v2, async SQLAlchemy and SQLite (WAL).

## Design
- **Atomic claim**: one `UPDATE ... RETURNING` leases jobs, so no job is handed out twice.
- **Visibility timeout**: an expired lease makes the job claimable again, so crashed workers lose nothing.
- **Lease tokens**: a stale worker cannot ack or nack a job that has been re-leased.
- **Poison-job protection**: a job that keeps expiring on its last attempt goes to the DLQ.
- **Idempotency**: the same `(queue, Idempotency-Key)` returns the original job.

## Run the tests
    pip install -e ".[dev]"
    pytest -v

## Roadmap
- [x] Phase 1: queue engine
- [ ] Phase 2: async worker pool and DLQ requeue controller
- [ ] Phase 3: REST API
