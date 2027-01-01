import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
from gateway import (  # noqa: E402
    ApiGateway, ApiKeyAuth, BoundedPriorityQueue, CircuitBreaker,
    IdempotencyStore, RateLimiter, Request, ResponseCache, TokenBucket,
    UpstreamError,
)


class TokenBucketTests(unittest.TestCase):
    def test_burst_then_refill(self):
        b = TokenBucket(capacity=3, refill_per_sec=1.0, now=0)
        self.assertTrue(all(b.allow(0)[0] for _ in range(3)))
        ok, retry = b.allow(0)
        self.assertFalse(ok)
        self.assertAlmostEqual(retry, 1.0)
        self.assertTrue(b.allow(1.0)[0])  # one token refilled

    def test_tokens_cap_at_capacity(self):
        b = TokenBucket(capacity=2, refill_per_sec=100, now=0)
        b.allow(0)
        self.assertTrue(b.allow(10)[0])
        self.assertTrue(b.allow(10)[0])
        self.assertFalse(b.allow(10)[0])


class CacheTests(unittest.TestCase):
    def test_ttl_expiry_and_hit_rate(self):
        c = ResponseCache(max_entries=10, ttl_seconds=60)
        c.put("k", {"v": 1}, now=0)
        self.assertEqual(c.get("k", now=10), {"v": 1})
        self.assertIsNone(c.get("k", now=61))
        self.assertEqual(c.expirations, 1)
        self.assertAlmostEqual(c.hit_rate, 0.5)

    def test_lru_eviction(self):
        c = ResponseCache(max_entries=2, ttl_seconds=999)
        c.put("a", 1, 0); c.put("b", 2, 0); c.get("a", 1)  # a now most-recent
        c.put("c", 3, 2)
        self.assertIsNone(c.get("b", 3))
        self.assertEqual(c.get("a", 3), 1)
        self.assertEqual(c.evictions, 1)


class CircuitBreakerTests(unittest.TestCase):
    def test_trips_fails_fast_and_recovers(self):
        cb = CircuitBreaker(failure_threshold=3, reset_seconds=30)
        for _ in range(3):
            self.assertTrue(cb.allow(0))
            cb.record(False, 0)
        self.assertEqual(cb.state, "open")
        self.assertFalse(cb.allow(10))          # fail fast during outage
        self.assertTrue(cb.allow(31))           # half-open probe
        cb.record(True, 31)
        self.assertEqual(cb.state, "closed")

    def test_half_open_failure_reopens(self):
        cb = CircuitBreaker(failure_threshold=1, reset_seconds=10)
        cb.record(False, 0)
        self.assertTrue(cb.allow(11))
        cb.record(False, 11)
        self.assertEqual(cb.state, "open")
        self.assertEqual(cb.trips, 2)


class QueueTests(unittest.TestCase):
    def test_priority_order_fifo_within_priority(self):
        q = BoundedPriorityQueue(capacity=10)
        q.push(1, "low"); q.push(9, "high-1"); q.push(9, "high-2"); q.push(5, "mid")
        self.assertEqual([q.pop() for _ in range(4)], ["high-1", "high-2", "mid", "low"])

    def test_load_shedding(self):
        q = BoundedPriorityQueue(capacity=2)
        q.push(1, "a"); q.push(1, "b")
        self.assertFalse(q.push(1, "c"))        # no better than queued: shed itself
        self.assertTrue(q.push(10, "urgent"))   # outranks queued: sheds one of them
        self.assertEqual(q.shed, 2)
        self.assertEqual(q.pop(), "urgent")


class IdempotencyTests(unittest.TestCase):
    def test_replay_and_conflict(self):
        s = IdempotencyStore()
        s.save("k1", "hash-a", "resp", now=0)
        self.assertEqual(s.lookup("k1", "hash-a", now=1), "resp")
        self.assertEqual(s.lookup("k1", "hash-b", now=1), "conflict")
        self.assertIsNone(s.lookup("k1", "hash-a", now=99999))  # TTL passed


class GatewayTests(unittest.TestCase):
    def setUp(self):
        self.auth = ApiKeyAuth({"alice": ("pro", "alice-key"), "bob": ("free", "bob-key")})
        self.calls = 0

        def upstream(req):
            self.calls += 1
            if req.path == "/boom":
                raise UpstreamError("down")
            return {"path": req.path}

        self.gw = ApiGateway(self.auth, upstream)

    def test_bad_key_401_and_never_reaches_upstream(self):
        r = self.gw.handle(Request("alice", "wrong", "GET", "/v1/x"), now=0)
        self.assertEqual(r.status, 401)
        self.assertEqual(self.calls, 0)

    def test_get_cached_second_time(self):
        r1 = self.gw.handle(Request("alice", "alice-key", "GET", "/v1/x"), now=0)
        r2 = self.gw.handle(Request("alice", "alice-key", "GET", "/v1/x"), now=1)
        self.assertFalse(r1.cached)
        self.assertTrue(r2.cached)
        self.assertEqual(self.calls, 1)

    def test_free_plan_rate_limited_with_retry_after(self):
        statuses = [self.gw.handle(Request("bob", "bob-key", "GET", f"/v1/{i}"), now=0).status
                    for i in range(30)]
        self.assertIn(429, statuses)
        r = self.gw.handle(Request("bob", "bob-key", "GET", "/v1/z"), now=0)
        self.assertEqual(r.status, 429)
        self.assertGreater(r.retry_after, 0)

    def test_idempotent_post_replays_without_second_upstream_call(self):
        req = Request("alice", "alice-key", "POST", "/v1/orders", body="o1",
                      idempotency_key="k-1")
        r1 = self.gw.handle(req, now=0)
        r2 = self.gw.handle(req, now=1)
        self.assertEqual((r1.status, r2.status), (200, 200))
        self.assertTrue(r2.cached)
        self.assertEqual(self.calls, 1)

    def test_idempotency_conflict_409(self):
        self.gw.handle(Request("alice", "alice-key", "POST", "/v1/orders",
                               body="o1", idempotency_key="k-1"), now=0)
        r = self.gw.handle(Request("alice", "alice-key", "POST", "/v1/orders",
                                   body="DIFFERENT", idempotency_key="k-1"), now=1)
        self.assertEqual(r.status, 409)

    def test_upstream_outage_opens_breaker_then_503(self):
        for i in range(5):
            r = self.gw.handle(Request("alice", "alice-key", "GET", "/boom"), now=i)
            self.assertEqual(r.status, 502)
        r = self.gw.handle(Request("alice", "alice-key", "GET", "/v1/ok"), now=6)
        self.assertEqual(r.status, 503)  # fail fast, upstream not called
        self.assertEqual(self.gw.stats()["breaker_state"], "open")

    def test_keys_not_stored_in_plaintext(self):
        stored = str(self.auth.clients)
        self.assertNotIn("alice-key", stored)

    def test_stats_shape(self):
        self.gw.handle(Request("alice", "alice-key", "GET", "/v1/x"), now=0)
        s = self.gw.stats()
        for key in ("status_counts", "p50_ms", "p95_ms", "cache_hit_rate", "rate_limited"):
            self.assertIn(key, s)


class RateLimiterTests(unittest.TestCase):
    def test_plans_have_different_budgets(self):
        rl = RateLimiter()
        free_ok = sum(rl.check("f", "free", 0)[0] for _ in range(50))
        pro_ok = sum(rl.check("p", "pro", 0)[0] for _ in range(50))
        self.assertEqual(free_ok, 20)
        self.assertEqual(pro_ok, 50)


if __name__ == "__main__":
    unittest.main()
