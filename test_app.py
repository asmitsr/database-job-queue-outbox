import json
import threading
import unittest
import urllib.request
from http.server import ThreadingHTTPServer

from app import DatabaseJobQueue, QueueError, make_handler


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


class QueueTest(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        # rng=1.0 makes backoff delays deterministic (cap * 1.0)
        self.q = DatabaseJobQueue(":memory:", clock=self.clock,
                                  rng=lambda: 1.0)

    def test_claim_ack_happy_path(self):
        job, created = self.q.enqueue(type_="send_email",
                                      payload={"to": "a@example.com"})
        self.assertTrue(created)
        claimed = self.q.claim("w1")
        self.assertEqual(len(claimed), 1)
        self.assertEqual(claimed[0]["id"], job["id"])
        self.assertEqual(claimed[0]["attempts"], 1)
        done = self.q.ack(job["id"], "w1", claimed[0]["fence"])
        self.assertEqual(done["state"], "done")
        self.assertEqual(self.q.claim("w1"), [])

    def test_priority_then_fifo_and_named_queues(self):
        self.q.enqueue(queue="mail", type_="low", priority=1)
        self.q.enqueue(queue="mail", type_="high", priority=9)
        self.q.enqueue(queue="sms", type_="other-queue", priority=99)
        claimed = self.q.claim("w1", queue="mail", batch=2)
        self.assertEqual([j["type"] for j in claimed], ["high", "low"])
        self.assertEqual(self.q.stats()["queues"]["sms"], {"ready": 1})

    def test_delayed_job_not_claimable_until_run_at(self):
        self.q.enqueue(type_="later", delay_seconds=60)
        self.assertEqual(self.q.claim("w1"), [])
        self.clock.t += 61
        self.assertEqual(len(self.q.claim("w1")), 1)

    def test_visibility_timeout_reclaim_and_fencing(self):
        job, _ = self.q.enqueue(type_="slow")
        first = self.q.claim("w1", visibility_seconds=10)[0]
        self.assertEqual(self.q.claim("w2"), [])  # invisible while leased
        self.clock.t += 11                        # w1 stalled past deadline
        second = self.q.claim("w2", visibility_seconds=10)[0]
        self.assertEqual(second["fence"], first["fence"] + 1)
        # The stale worker can no longer ack/fail/heartbeat the job.
        for stale in (lambda: self.q.ack(job["id"], "w1", first["fence"]),
                      lambda: self.q.fail(job["id"], "w1", first["fence"]),
                      lambda: self.q.heartbeat(job["id"], "w1", first["fence"])):
            with self.assertRaises(QueueError) as ctx:
                stale()
            self.assertEqual(ctx.exception.status, 409)
        self.assertEqual(self.q.ack(job["id"], "w2", second["fence"])["state"],
                         "done")

    def test_heartbeat_extends_visibility(self):
        job, _ = self.q.enqueue(type_="long")
        claimed = self.q.claim("w1", visibility_seconds=10)[0]
        self.clock.t += 9
        self.q.heartbeat(job["id"], "w1", claimed["fence"], extend_seconds=10)
        self.clock.t += 9  # past original deadline, within extension
        self.assertEqual(self.q.claim("w2"), [])

    def test_fail_backoff_dead_letter_and_requeue(self):
        job, _ = self.q.enqueue(type_="flaky", max_attempts=2)
        first = self.q.claim("w1")[0]
        failed = self.q.fail(job["id"], "w1", first["fence"], error="boom")
        self.assertEqual(failed["state"], "ready")
        self.assertEqual(failed["run_at"], self.clock.t + 2)  # 2^1, rng=1
        self.assertEqual(self.q.claim("w1"), [])              # backing off
        self.clock.t += 3
        second = self.q.claim("w1")[0]
        dead = self.q.fail(job["id"], "w1", second["fence"], error="boom2")
        self.assertEqual(dead["state"], "dead")
        self.assertEqual(dead["last_error"], "boom2")
        revived = self.q.requeue_dead(job["id"])
        self.assertEqual((revived["state"], revived["attempts"]), ("ready", 0))
        with self.assertRaises(QueueError):  # no longer dead
            self.q.requeue_dead(job["id"])

    def test_worker_death_on_final_attempt_dead_letters(self):
        job, _ = self.q.enqueue(type_="once", max_attempts=1)
        self.q.claim("w1", visibility_seconds=5)
        self.clock.t += 6  # worker never acked; no attempts left
        self.assertEqual(self.q.claim("w2"), [])
        self.assertEqual(self.q.get_job(job["id"])["state"], "dead")

    def test_unique_key_idempotent_enqueue(self):
        first, created = self.q.enqueue(type_="welcome", unique_key="user-7")
        again, created_again = self.q.enqueue(type_="welcome",
                                              unique_key="user-7")
        self.assertTrue(created)
        self.assertFalse(created_again)
        self.assertEqual(first["id"], again["id"])
        self.assertEqual(len(self.q.claim("w1", batch=10)), 1)

    def test_transactional_outbox_is_atomic_and_idempotent(self):
        record, job, created = self.q.enqueue_with_record(
            "order", {"total": 42}, type_="send_receipt",
            payload={"order_total": 42}, unique_key="order-1-receipt")
        self.assertTrue(created)
        self.assertEqual(record["kind"], "order")
        # Retried transaction: no second record, no second job.
        record2, job2, created2 = self.q.enqueue_with_record(
            "order", {"total": 42}, type_="send_receipt",
            payload={"order_total": 42}, unique_key="order-1-receipt")
        self.assertFalse(created2)
        self.assertIsNone(record2)
        self.assertEqual(job["id"], job2["id"])
        count = self.q._db.execute("SELECT COUNT(*) AS n FROM records").fetchone()
        self.assertEqual(count["n"], 1)

    def test_concurrent_claims_never_double_claim(self):
        for n in range(50):
            self.q.enqueue(type_=f"job-{n}")
        claimed_ids, lock = [], threading.Lock()

        def worker(name):
            while True:
                jobs = self.q.claim(name, batch=3)
                if not jobs:
                    return
                with lock:
                    claimed_ids.extend(j["id"] for j in jobs)

        threads = [threading.Thread(target=worker, args=(f"w{n}",))
                   for n in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(len(claimed_ids), 50)
        self.assertEqual(len(set(claimed_ids)), 50)  # each exactly once

    def test_validation(self):
        for kwargs in ({"type_": ""}, {"type_": "x", "payload": [1]},
                       {"type_": "x", "max_attempts": 0},
                       {"type_": "x", "delay_seconds": -1}):
            with self.assertRaises(QueueError):
                self.q.enqueue(**kwargs)
        with self.assertRaises(QueueError):
            self.q.claim("w1", batch=0)
        with self.assertRaises(QueueError):
            self.q.get_job("nope")


class HttpTest(unittest.TestCase):
    def test_http_flow(self):
        server = ThreadingHTTPServer(
            ("127.0.0.1", 0), make_handler(DatabaseJobQueue(":memory:")))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_address[1]}"
        try:
            def call(method, path, body=None):
                req = urllib.request.Request(
                    base + path, method=method,
                    data=json.dumps(body).encode() if body is not None else None,
                    headers={"Content-Type": "application/json"})
                with urllib.request.urlopen(req) as resp:
                    return resp.status, json.loads(resp.read())

            self.assertEqual(call("GET", "/health")[1], {"status": "ok"})
            status, txn = call("POST", "/transactions", {
                "record": {"kind": "order", "data": {"total": 9}},
                "job": {"type": "send_receipt", "unique_key": "r-1"}})
            self.assertEqual(status, 201)
            _, claimed = call("POST", "/jobs/claim", {"worker_id": "w1"})
            job = claimed["jobs"][0]
            self.assertEqual(job["id"], txn["job"]["id"])
            _, done = call("POST", f"/jobs/{job['id']}/ack",
                           {"worker_id": "w1", "fence": job["fence"]})
            self.assertEqual(done["state"], "done")
            _, stats = call("GET", "/stats")
            self.assertEqual(stats["queues"]["default"], {"done": 1})
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
