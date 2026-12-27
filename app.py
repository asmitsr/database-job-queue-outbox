"""Job queue built on the database you already have.

Core ideas demonstrated:
- You may not need a broker. A jobs table plus one atomic claim
  statement is a durable queue: ``UPDATE ... WHERE id = (SELECT id ...
  ORDER BY priority DESC, run_at LIMIT 1) RETURNING ...`` picks and
  marks a job in a single step, so two workers can never claim the
  same row. (In PostgreSQL this is the famous
  ``FOR UPDATE SKIP LOCKED`` pattern; SQLite serializes writers, which
  gives the same guarantee with less concurrency.)
- Named queues, priorities, delayed/scheduled jobs (``run_at``) and
  batch claiming, so one poll can grab up to N jobs.
- Visibility timeout + fencing token: claiming sets a deadline and
  increments ``fence``. If a worker stalls past the deadline another
  worker reclaims the job with a higher fence; the stale worker's
  ack/fail/heartbeat are then rejected by token mismatch, not just by
  worker name. Heartbeats extend the deadline for long jobs.
- Transactional outbox: ``POST /transactions`` writes a business
  record and its job in ONE transaction. Either both exist or neither
  does -- no "order saved but email job lost" (or the reverse), which
  is the dual-write bug a separate broker cannot prevent.
- Retries with exponential backoff + full jitter, a dead-letter state
  after ``max_attempts``, and manual requeue from dead.
- Idempotent enqueue via ``unique_key``: a retried producer gets the
  original job back instead of a duplicate.

Python 3 standard library only. Run:  python3 app.py   (PORT env, default 8015)
"""
import json
import os
import random
import sqlite3
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse


def _is_int(v):
    return isinstance(v, int) and not isinstance(v, bool)


def _is_num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


class QueueError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status
        self.message = message


class DatabaseJobQueue:
    """SQLite-backed queue. ``clock`` and ``rng`` injectable for tests."""

    def __init__(self, db_path="jobs.db", clock=None, rng=None):
        self._clock = clock or time.time
        self._rng = rng or random.random
        self._lock = threading.Lock()
        self._db = sqlite3.connect(db_path, check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        with self._lock:
            if db_path != ":memory:":
                # WAL lets readers proceed while a claim writes; busy
                # timeout absorbs brief writer contention between
                # processes sharing the file.
                self._db.execute("PRAGMA journal_mode=WAL")
                self._db.execute("PRAGMA busy_timeout=5000")
            self._db.executescript(
                """CREATE TABLE IF NOT EXISTS jobs (
                       id TEXT PRIMARY KEY,
                       queue TEXT NOT NULL,
                       type TEXT NOT NULL,
                       payload TEXT NOT NULL,
                       state TEXT NOT NULL,  -- ready|running|done|dead
                       priority INTEGER NOT NULL DEFAULT 0,
                       run_at REAL NOT NULL,
                       attempts INTEGER NOT NULL DEFAULT 0,
                       max_attempts INTEGER NOT NULL DEFAULT 5,
                       unique_key TEXT UNIQUE,
                       claimed_by TEXT,
                       fence INTEGER NOT NULL DEFAULT 0,
                       visible_until REAL,
                       last_error TEXT,
                       created_at REAL NOT NULL,
                       updated_at REAL NOT NULL
                   );
                   CREATE INDEX IF NOT EXISTS idx_jobs_claim
                       ON jobs(queue, state, run_at, priority);
                   CREATE TABLE IF NOT EXISTS records (
                       id TEXT PRIMARY KEY,
                       kind TEXT NOT NULL,
                       data TEXT NOT NULL,
                       created_at REAL NOT NULL
                   );""")
            self._db.commit()

    # -- validation -------------------------------------------------------
    @staticmethod
    def _check_job_fields(queue, type_, payload, priority, delay_seconds,
                          max_attempts, unique_key):
        if not isinstance(queue, str) or not queue.strip() or len(queue) > 64:
            raise QueueError(400, "queue must be a non-empty string (max 64 chars)")
        if not isinstance(type_, str) or not type_.strip() or len(type_) > 128:
            raise QueueError(400, "type must be a non-empty string (max 128 chars)")
        if not isinstance(payload, dict):
            raise QueueError(400, "payload must be a JSON object")
        if not _is_int(priority):
            raise QueueError(400, "priority must be an integer")
        if not _is_num(delay_seconds) or not 0 <= delay_seconds <= 7 * 86400:
            raise QueueError(400, "delay_seconds must be a number in 0..604800")
        if not _is_int(max_attempts) or not 1 <= max_attempts <= 100:
            raise QueueError(400, "max_attempts must be an integer in 1..100")
        if unique_key is not None and (
                not isinstance(unique_key, str) or not unique_key):
            raise QueueError(400, "unique_key must be a non-empty string")

    @staticmethod
    def _view(row):
        view = dict(row)
        view["payload"] = json.loads(view["payload"])
        return view

    def _insert_job(self, now, queue, type_, payload, priority,
                    delay_seconds, max_attempts, unique_key):
        """Insert inside the caller's transaction. Returns (row, created)."""
        if unique_key:
            existing = self._db.execute(
                "SELECT * FROM jobs WHERE unique_key=?",
                (unique_key,)).fetchone()
            if existing:
                return existing, False
        job_id = uuid.uuid4().hex
        self._db.execute(
            "INSERT INTO jobs (id, queue, type, payload, state, priority, "
            "run_at, max_attempts, unique_key, created_at, updated_at) "
            "VALUES (?,?,?,?,'ready',?,?,?,?,?,?)",
            (job_id, queue, type_, json.dumps(payload), priority,
             now + delay_seconds, max_attempts, unique_key, now, now))
        return self._db.execute("SELECT * FROM jobs WHERE id=?",
                                (job_id,)).fetchone(), True

    # -- API --------------------------------------------------------------
    def enqueue(self, queue="default", type_=None, payload=None, priority=0,
                delay_seconds=0, max_attempts=5, unique_key=None):
        payload = {} if payload is None else payload
        self._check_job_fields(queue, type_, payload, priority,
                               delay_seconds, max_attempts, unique_key)
        now = self._clock()
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                row, created = self._insert_job(
                    now, queue, type_, payload, priority, delay_seconds,
                    max_attempts, unique_key)
                self._db.commit()
            except Exception:
                self._db.rollback()
                raise
            return self._view(row), created

    def enqueue_with_record(self, record_kind, record_data, **job_kwargs):
        """Transactional outbox: business record + job, atomically."""
        if not isinstance(record_kind, str) or not record_kind.strip():
            raise QueueError(400, "record.kind must be a non-empty string")
        if not isinstance(record_data, dict):
            raise QueueError(400, "record.data must be a JSON object")
        job_kwargs.setdefault("queue", "default")
        job_kwargs.setdefault("payload", {})
        job_kwargs.setdefault("priority", 0)
        job_kwargs.setdefault("delay_seconds", 0)
        job_kwargs.setdefault("max_attempts", 5)
        job_kwargs.setdefault("unique_key", None)
        self._check_job_fields(job_kwargs["queue"], job_kwargs.get("type_"),
                               job_kwargs["payload"], job_kwargs["priority"],
                               job_kwargs["delay_seconds"],
                               job_kwargs["max_attempts"],
                               job_kwargs["unique_key"])
        now = self._clock()
        record_id = uuid.uuid4().hex
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._db.execute("INSERT INTO records VALUES (?,?,?,?)",
                                 (record_id, record_kind,
                                  json.dumps(record_data), now))
                row, created = self._insert_job(
                    now, job_kwargs["queue"], job_kwargs["type_"],
                    job_kwargs["payload"], job_kwargs["priority"],
                    job_kwargs["delay_seconds"], job_kwargs["max_attempts"],
                    job_kwargs["unique_key"])
                if not created:
                    # Same unique_key as an earlier transaction: roll the
                    # record back too, so a retried request is a no-op
                    # rather than a second record pointing at one job.
                    self._db.rollback()
                    return None, self._view(row), False
                self._db.commit()
            except Exception:
                self._db.rollback()
                raise
            record = {"id": record_id, "kind": record_kind,
                      "data": record_data, "created_at": now}
            return record, self._view(row), True

    def claim(self, worker_id, queue="default", batch=1,
              visibility_seconds=30):
        """Atomically claim up to ``batch`` ready (or visibility-expired)
        jobs, highest priority first. Each claim bumps the fence."""
        if not isinstance(worker_id, str) or not worker_id:
            raise QueueError(400, "worker_id must be a non-empty string")
        if not isinstance(queue, str) or not queue:
            raise QueueError(400, "queue must be a non-empty string")
        if not _is_int(batch) or not 1 <= batch <= 100:
            raise QueueError(400, "batch must be an integer in 1..100")
        if not _is_num(visibility_seconds) \
                or not 1 <= visibility_seconds <= 3600:
            raise QueueError(400, "visibility_seconds must be in 1..3600")
        now = self._clock()
        claimed = []
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                # Jobs whose worker died mid-flight: back to ready, or
                # dead if that was their last attempt.
                self._db.execute(
                    "UPDATE jobs SET state='dead', claimed_by=NULL, "
                    "last_error='visibility timeout on final attempt', "
                    "updated_at=? WHERE state='running' "
                    "AND visible_until<=? AND attempts>=max_attempts",
                    (now, now))
                for _ in range(batch):
                    # The claim itself: pick + mark + fence in ONE
                    # statement (PostgreSQL: ... FOR UPDATE SKIP LOCKED).
                    row = self._db.execute(
                        "UPDATE jobs SET state='running', claimed_by=?, "
                        "attempts=attempts+1, fence=fence+1, "
                        "visible_until=?, updated_at=? "
                        "WHERE id = (SELECT id FROM jobs WHERE queue=? AND "
                        "  run_at<=? AND (state='ready' OR "
                        "  (state='running' AND visible_until<=?)) "
                        "  ORDER BY priority DESC, run_at, created_at "
                        "  LIMIT 1) RETURNING *",
                        (worker_id, now + visibility_seconds, now,
                         queue, now, now)).fetchone()
                    if row is None:
                        break
                    claimed.append(self._view(row))
                self._db.commit()
            except Exception:
                self._db.rollback()
                raise
        return claimed

    def _owned(self, job_id, worker_id, fence):
        row = self._db.execute("SELECT * FROM jobs WHERE id=?",
                               (job_id,)).fetchone()
        if row is None:
            raise QueueError(404, "job not found")
        if row["state"] != "running" or row["claimed_by"] != worker_id \
                or row["fence"] != fence:
            raise QueueError(
                409, "stale claim: job is not held by this worker/fence")
        return row

    @staticmethod
    def _check_owner_args(worker_id, fence):
        if not isinstance(worker_id, str) or not worker_id:
            raise QueueError(400, "worker_id must be a non-empty string")
        if not _is_int(fence) or fence < 1:
            raise QueueError(400, "fence must be a positive integer")

    def heartbeat(self, job_id, worker_id, fence, extend_seconds=30):
        self._check_owner_args(worker_id, fence)
        if not _is_num(extend_seconds) or not 1 <= extend_seconds <= 3600:
            raise QueueError(400, "extend_seconds must be in 1..3600")
        now = self._clock()
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._owned(job_id, worker_id, fence)
                self._db.execute(
                    "UPDATE jobs SET visible_until=?, updated_at=? WHERE id=?",
                    (now + extend_seconds, now, job_id))
                self._db.commit()
            except Exception:
                self._db.rollback()
                raise
        return self.get_job(job_id)

    def ack(self, job_id, worker_id, fence):
        self._check_owner_args(worker_id, fence)
        now = self._clock()
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._owned(job_id, worker_id, fence)
                self._db.execute(
                    "UPDATE jobs SET state='done', claimed_by=NULL, "
                    "visible_until=NULL, updated_at=? WHERE id=?",
                    (now, job_id))
                self._db.commit()
            except Exception:
                self._db.rollback()
                raise
        return self.get_job(job_id)

    def fail(self, job_id, worker_id, fence, error=""):
        """Retry with exponential backoff + full jitter, or dead-letter."""
        self._check_owner_args(worker_id, fence)
        if not isinstance(error, str):
            raise QueueError(400, "error must be a string")
        now = self._clock()
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                row = self._owned(job_id, worker_id, fence)
                if row["attempts"] >= row["max_attempts"]:
                    self._db.execute(
                        "UPDATE jobs SET state='dead', claimed_by=NULL, "
                        "visible_until=NULL, last_error=?, updated_at=? "
                        "WHERE id=?", (error[:500], now, job_id))
                else:
                    cap = min(300.0, 2.0 ** row["attempts"])
                    delay = cap * self._rng()  # full jitter in [0, cap]
                    self._db.execute(
                        "UPDATE jobs SET state='ready', claimed_by=NULL, "
                        "visible_until=NULL, run_at=?, last_error=?, "
                        "updated_at=? WHERE id=?",
                        (now + delay, error[:500], now, job_id))
                self._db.commit()
            except Exception:
                self._db.rollback()
                raise
        return self.get_job(job_id)

    def requeue_dead(self, job_id):
        now = self._clock()
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                row = self._db.execute("SELECT * FROM jobs WHERE id=?",
                                       (job_id,)).fetchone()
                if row is None:
                    raise QueueError(404, "job not found")
                if row["state"] != "dead":
                    raise QueueError(409, f"job is {row['state']}, not dead")
                self._db.execute(
                    "UPDATE jobs SET state='ready', attempts=0, run_at=?, "
                    "last_error=NULL, updated_at=? WHERE id=?",
                    (now, now, job_id))
                self._db.commit()
            except Exception:
                self._db.rollback()
                raise
        return self.get_job(job_id)

    def get_job(self, job_id):
        with self._lock:
            row = self._db.execute("SELECT * FROM jobs WHERE id=?",
                                   (job_id,)).fetchone()
        if row is None:
            raise QueueError(404, "job not found")
        return self._view(row)

    def stats(self):
        with self._lock:
            rows = self._db.execute(
                "SELECT queue, state, COUNT(*) AS n FROM jobs "
                "GROUP BY queue, state").fetchall()
        queues = {}
        for r in rows:
            queues.setdefault(r["queue"], {})[r["state"]] = r["n"]
        return {"queues": queues}


# -- HTTP layer ------------------------------------------------------------

def make_handler(queue):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _body(self):
            length = int(self.headers.get("Content-Length") or 0)
            if length > 64 * 1024:
                raise QueueError(413, "request body too large")
            raw = self.rfile.read(length) if length else b"{}"
            try:
                body = json.loads(raw or b"{}")
            except json.JSONDecodeError:
                raise QueueError(400, "body must be valid JSON")
            if not isinstance(body, dict):
                raise QueueError(400, "body must be a JSON object")
            return body

        @staticmethod
        def _job_kwargs(body):
            return {"queue": body.get("queue", "default"),
                    "type_": body.get("type"),
                    "payload": body.get("payload", {}),
                    "priority": body.get("priority", 0),
                    "delay_seconds": body.get("delay_seconds", 0),
                    "max_attempts": body.get("max_attempts", 5),
                    "unique_key": body.get("unique_key")}

        def do_GET(self):
            parsed = urlparse(self.path)
            try:
                if parsed.path == "/health":
                    self._send(200, {"status": "ok"})
                elif parsed.path == "/stats":
                    self._send(200, queue.stats())
                elif parsed.path.startswith("/jobs/"):
                    self._send(200, queue.get_job(parsed.path[len("/jobs/"):]))
                else:
                    self._send(404, {"error": "not found"})
            except QueueError as e:
                self._send(e.status, {"error": e.message})

        def do_POST(self):
            path = urlparse(self.path).path
            try:
                body = self._body()
                if path == "/jobs":
                    job, created = queue.enqueue(**self._job_kwargs(body))
                    self._send(201 if created else 200, job)
                elif path == "/transactions":
                    record = body.get("record") or {}
                    rec, job, created = queue.enqueue_with_record(
                        record.get("kind"), record.get("data"),
                        **self._job_kwargs(body.get("job") or {}))
                    self._send(201 if created else 200,
                               {"record": rec, "job": job})
                elif path == "/jobs/claim":
                    jobs = queue.claim(
                        body.get("worker_id"), queue=body.get("queue", "default"),
                        batch=body.get("batch", 1),
                        visibility_seconds=body.get("visibility_seconds", 30))
                    self._send(200, {"jobs": jobs})
                elif path.startswith("/jobs/") and path.endswith("/ack"):
                    job_id = path[len("/jobs/"):-len("/ack")]
                    self._send(200, queue.ack(job_id, body.get("worker_id"),
                                              body.get("fence")))
                elif path.startswith("/jobs/") and path.endswith("/fail"):
                    job_id = path[len("/jobs/"):-len("/fail")]
                    self._send(200, queue.fail(job_id, body.get("worker_id"),
                                               body.get("fence"),
                                               body.get("error", "")))
                elif path.startswith("/jobs/") and path.endswith("/heartbeat"):
                    job_id = path[len("/jobs/"):-len("/heartbeat")]
                    self._send(200, queue.heartbeat(
                        job_id, body.get("worker_id"), body.get("fence"),
                        body.get("extend_seconds", 30)))
                elif path.startswith("/jobs/") and path.endswith("/requeue"):
                    job_id = path[len("/jobs/"):-len("/requeue")]
                    self._send(200, queue.requeue_dead(job_id))
                else:
                    self._send(404, {"error": "not found"})
            except QueueError as e:
                self._send(e.status, {"error": e.message})

    return Handler


def main():
    port = int(os.environ.get("PORT", "8015"))
    queue = DatabaseJobQueue(os.environ.get("DB_PATH", "jobs.db"))
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(queue))
    print(f"database job queue listening on http://127.0.0.1:{port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
