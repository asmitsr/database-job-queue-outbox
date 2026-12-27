# Database Job Queue

A durable job queue built on the database you already run — atomic
claiming, visibility timeouts with fencing tokens, scheduled and
prioritized jobs, batch claims, and a transactional outbox. No broker
to operate until you actually outgrow this.

Python 3 standard library only, SQLite (WAL mode) for storage.
No dependencies.

## The lesson

"Add Redis/Kafka for background jobs" is often premature. A jobs table
gets you surprisingly far if the claim is atomic:

- **Atomic claim.** Picking the next job and marking it running is one
  `UPDATE ... WHERE id = (SELECT ... ORDER BY priority DESC, run_at
  LIMIT 1) RETURNING ...` statement, so two workers can never claim
  the same row. In PostgreSQL the same pattern is spelled
  `SELECT ... FOR UPDATE SKIP LOCKED`; SQLite serializes writers,
  which gives the same guarantee at lower concurrency.
- **Visibility timeout + fencing token.** A claim hides the job until
  a deadline and increments a `fence` counter. If the worker stalls,
  another worker reclaims the job with a higher fence — and the stale
  worker's ack/fail/heartbeat are rejected by token mismatch. Checking
  the worker *name* is not enough: the same worker can hold a stale
  claim. Long jobs heartbeat to extend their deadline.
- **Transactional outbox.** The classic dual-write bug: save the order,
  crash before enqueueing the receipt email (or enqueue, then fail to
  save). `POST /transactions` writes the business record and its job
  in one database transaction — both exist or neither does. A separate
  broker cannot give you this; the outbox pattern is how production
  systems bridge a database and a broker safely.
- **Retries that don't stampede.** Failures retry with exponential
  backoff plus full jitter (random in `[0, min(300, 2^attempt)]`), so
  a thousand jobs failing together don't all retry in the same second.
  After `max_attempts` a job dead-letters for inspection and can be
  manually requeued. A worker dying on its final attempt also
  dead-letters instead of looping forever.
- **The queue ergonomics**: named queues, priorities, delayed jobs
  (`delay_seconds` → `run_at`), batch claiming, and idempotent enqueue
  via `unique_key` so producer retries don't duplicate work.

Delivery is at-least-once: handlers must be idempotent, as with any
queue.

## Architecture

```
producer ──POST /jobs──────────────┐
producer ──POST /transactions──▶ records + jobs (one txn = outbox)
                                   ▼
                              ┌─────────┐  claim: one atomic UPDATE
worker ──POST /jobs/claim───▶ │  jobs   │  (priority, run_at order)
worker ──ack / fail / heartbeat┘         │  fence checked on every
                              states: ready → running → done
                                         ↑  fail: backoff ┘
                                         └─ dead (max attempts) → requeue
```

## API

| Method | Path | Body | Notes |
|---|---|---|---|
| GET | `/health` | — | `{"status":"ok"}` |
| POST | `/jobs` | `type`, optional `queue`, `payload`, `priority`, `delay_seconds`, `max_attempts`, `unique_key` | 201; 200 if `unique_key` already existed |
| POST | `/transactions` | `record: {kind, data}`, `job: {...}` | record + job atomically; 200 with `record: null` on idempotent retry |
| POST | `/jobs/claim` | `worker_id`, optional `queue`, `batch`, `visibility_seconds` | `{"jobs": [...]}` each with its `fence` |
| POST | `/jobs/{id}/ack` | `worker_id`, `fence` | 409 if the claim is stale |
| POST | `/jobs/{id}/fail` | `worker_id`, `fence`, `error` | backoff retry or dead-letter |
| POST | `/jobs/{id}/heartbeat` | `worker_id`, `fence`, `extend_seconds` | extend visibility deadline |
| POST | `/jobs/{id}/requeue` | — | dead → ready, attempts reset |
| GET | `/jobs/{id}` | — | one job |
| GET | `/stats` | — | counts per queue per state |

```bash
python3 app.py &                                   # PORT=8015 default

# Outbox: order + receipt job in one transaction
curl -s -X POST localhost:8015/transactions -H 'Content-Type: application/json' -d '{
  "record": {"kind": "order", "data": {"total": 42}},
  "job": {"type": "send_receipt", "queue": "mail",
          "payload": {"order_total": 42}, "unique_key": "order-1-receipt"}}'

curl -s -X POST localhost:8015/jobs -H 'Content-Type: application/json' \
  -d '{"type": "resize_image", "priority": 5, "delay_seconds": 60}'

# Claim (note the fence), then ack with it
curl -s -X POST localhost:8015/jobs/claim -H 'Content-Type: application/json' \
  -d '{"worker_id": "w1", "queue": "mail", "batch": 5}'
curl -s -X POST localhost:8015/jobs/<id>/ack -H 'Content-Type: application/json' \
  -d '{"worker_id": "w1", "fence": 1}'
curl -s localhost:8015/stats
```

## Run / test

```bash
python3 app.py            # PORT and DB_PATH env vars optional
python3 -m unittest -v    # 12 tests
```

Tests cover claim/ack, priority + named queues, delayed jobs,
visibility-timeout reclaim with fencing (stale ack/fail/heartbeat all
rejected), heartbeat extension, backoff timing, dead-letter and
requeue, worker death on the final attempt, idempotent enqueue,
outbox atomicity/idempotency, 10 workers claiming 50 jobs with each
claimed exactly once, validation, and the HTTP flow. A fake clock and
fixed jitter source make timing deterministic.

## Scaling this to production (honest notes)

Single-node SQLite; no PostgreSQL/Redis/Kafka is used. This design is
deliberately the one that ports:

- **PostgreSQL**: the claim becomes `SELECT ... FOR UPDATE SKIP
  LOCKED` inside a short transaction, letting many workers claim in
  parallel without blocking each other; an index on
  `(queue, run_at, priority) WHERE state='ready'` keeps claims fast.
  This is how real systems (e.g. Oban, graphile-worker, pg-boss) run
  serious queues on Postgres alone.
- **Polling cost**: workers poll; `LISTEN/NOTIFY` (Postgres) or a
  short poll interval trades latency against load. Batch claiming
  amortizes each poll.
- **When to add a broker**: sustained throughput beyond what row
  locking comfortably handles, fan-out to many consumer groups, or
  strict ordering/streaming needs. The outbox table then becomes the
  bridge: a relay publishes committed outbox rows to the broker, so
  the dual-write bug stays solved.
- **Operations**: dead-letter depth and oldest-ready-job age are the
  two alerts that matter; both are one query against this schema.
