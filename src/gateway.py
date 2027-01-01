"""ThrottleGate: a production-shaped API gateway core in pure stdlib Python.

Implements the pieces a real gateway needs before traffic reaches a service:
per-client token-bucket rate limiting, an LRU+TTL response cache, a circuit
breaker around the upstream, a bounded priority queue with load shedding,
idempotency keys for safe retries, API-key auth (constant-time compare of
hashes, keys never stored in plain text), and latency/throughput metrics.

No external dependencies, no secrets in code: client keys are injected by the
caller (from environment/secret manager in a real deployment).
"""
from __future__ import annotations

import hashlib
import heapq
import hmac
import itertools
import time
import uuid
from collections import OrderedDict, deque
from dataclasses import dataclass, field


# --------------------------------------------------------------------------- #
# Rate limiting: token bucket (burst-friendly, smooth refill)
# --------------------------------------------------------------------------- #
class TokenBucket:
    def __init__(self, capacity: float, refill_per_sec: float, now: float = 0.0):
        self.capacity = capacity
        self.refill = refill_per_sec
        self.tokens = capacity
        self.updated = now

    def allow(self, now: float, cost: float = 1.0) -> tuple[bool, float]:
        """Return (allowed, retry_after_seconds)."""
        elapsed = max(0.0, now - self.updated)
        self.tokens = min(self.capacity, self.tokens + elapsed * self.refill)
        self.updated = now
        if self.tokens >= cost:
            self.tokens -= cost
            return True, 0.0
        deficit = cost - self.tokens
        return False, deficit / self.refill if self.refill else float("inf")


class RateLimiter:
    """One bucket per client; unknown clients get the default plan."""

    PLANS = {"free": (20, 5.0), "pro": (200, 50.0), "internal": (5000, 2000.0)}

    def __init__(self):
        self.buckets: dict[str, TokenBucket] = {}
        self.rejected = 0

    def check(self, client_id: str, plan: str, now: float) -> tuple[bool, float]:
        bucket = self.buckets.get(client_id)
        if bucket is None:
            cap, refill = self.PLANS.get(plan, self.PLANS["free"])
            bucket = self.buckets[client_id] = TokenBucket(cap, refill, now)
        ok, retry = bucket.allow(now)
        if not ok:
            self.rejected += 1
        return ok, retry


# --------------------------------------------------------------------------- #
# Response cache: LRU eviction + TTL expiry + hit/miss accounting
# --------------------------------------------------------------------------- #
class ResponseCache:
    def __init__(self, max_entries: int = 512, ttl_seconds: float = 60.0):
        self.max_entries = max_entries
        self.ttl = ttl_seconds
        self.store: OrderedDict[str, tuple[float, object]] = OrderedDict()
        self.hits = self.misses = self.evictions = self.expirations = 0

    def get(self, key: str, now: float):
        entry = self.store.get(key)
        if entry is None:
            self.misses += 1
            return None
        stored_at, value = entry
        if now - stored_at > self.ttl:
            del self.store[key]
            self.expirations += 1
            self.misses += 1
            return None
        self.store.move_to_end(key)
        self.hits += 1
        return value

    def put(self, key: str, value, now: float) -> None:
        self.store[key] = (now, value)
        self.store.move_to_end(key)
        while len(self.store) > self.max_entries:
            self.store.popitem(last=False)
            self.evictions += 1

    @property
    def hit_rate(self) -> float:
        total = self.hits + self.misses
        return self.hits / total if total else 0.0


# --------------------------------------------------------------------------- #
# Circuit breaker: closed -> open (fail fast) -> half-open (probe) -> closed
# --------------------------------------------------------------------------- #
class CircuitBreaker:
    def __init__(self, failure_threshold: int = 5, reset_seconds: float = 30.0):
        self.threshold = failure_threshold
        self.reset = reset_seconds
        self.state = "closed"
        self.failures = 0
        self.opened_at = 0.0
        self.trips = 0
        self.rejected_fast = 0

    def allow(self, now: float) -> bool:
        if self.state == "open":
            if now - self.opened_at >= self.reset:
                self.state = "half-open"
                return True
            self.rejected_fast += 1
            return False
        return True

    def record(self, success: bool, now: float) -> None:
        if success:
            self.failures = 0
            self.state = "closed"
            return
        self.failures += 1
        if self.state == "half-open" or self.failures >= self.threshold:
            self.state = "open"
            self.opened_at = now
            self.trips += 1


# --------------------------------------------------------------------------- #
# Bounded priority queue with load shedding (backpressure)
# --------------------------------------------------------------------------- #
class BoundedPriorityQueue:
    """Higher priority first, FIFO within a priority. When full, a new job is
    admitted only by shedding the lowest-priority queued job if it outranks it;
    otherwise the new job itself is shed (503-style backpressure)."""

    def __init__(self, capacity: int = 1000):
        self.capacity = capacity
        self.heap: list = []
        self.seq = itertools.count()
        self.shed = 0
        self.admitted = 0

    def push(self, priority: int, job) -> bool:
        entry = (-priority, next(self.seq), job)
        if len(self.heap) < self.capacity:
            heapq.heappush(self.heap, entry)
            self.admitted += 1
            return True
        # Full: find the lowest-priority queued job (largest -priority key).
        worst = max(range(len(self.heap)), key=lambda i: self.heap[i][0])
        if -priority < self.heap[worst][0]:  # new job outranks the worst queued
            self.heap[worst] = entry
            heapq.heapify(self.heap)
            self.shed += 1
            self.admitted += 1
            return True
        self.shed += 1
        return False

    def pop(self):
        if not self.heap:
            return None
        return heapq.heappop(self.heap)[2]

    def __len__(self):
        return len(self.heap)


# --------------------------------------------------------------------------- #
# Idempotency: same key + same payload replays the first response
# --------------------------------------------------------------------------- #
class IdempotencyStore:
    def __init__(self, ttl_seconds: float = 3600.0):
        self.ttl = ttl_seconds
        self.records: dict[str, tuple[float, str, object]] = {}
        self.replays = 0
        self.conflicts = 0

    def lookup(self, key: str, payload_hash: str, now: float):
        rec = self.records.get(key)
        if rec is None or now - rec[0] > self.ttl:
            return None
        if rec[1] != payload_hash:
            self.conflicts += 1
            return "conflict"
        self.replays += 1
        return rec[2]

    def save(self, key: str, payload_hash: str, response, now: float) -> None:
        self.records[key] = (now, payload_hash, response)


# --------------------------------------------------------------------------- #
# Auth: store only SHA-256 hashes of API keys, compare in constant time
# --------------------------------------------------------------------------- #
class ApiKeyAuth:
    def __init__(self, client_keys: dict[str, tuple[str, str]]):
        """client_keys: client_id -> (plan, plaintext key). Hashed at rest."""
        self.clients = {
            cid: (plan, hashlib.sha256(key.encode()).hexdigest())
            for cid, (plan, key) in client_keys.items()
        }

    def authenticate(self, client_id: str, presented_key: str) -> str | None:
        record = self.clients.get(client_id)
        if record is None or not presented_key:
            return None
        plan, stored_hash = record
        presented_hash = hashlib.sha256(presented_key.encode()).hexdigest()
        return plan if hmac.compare_digest(presented_hash, stored_hash) else None


# --------------------------------------------------------------------------- #
# Metrics
# --------------------------------------------------------------------------- #
@dataclass
class Metrics:
    latencies_ms: deque = field(default_factory=lambda: deque(maxlen=100_000))
    status_counts: dict = field(default_factory=dict)

    def record(self, status: int, latency_ms: float) -> None:
        self.latencies_ms.append(latency_ms)
        self.status_counts[status] = self.status_counts.get(status, 0) + 1

    def percentile(self, pct: float) -> float:
        if not self.latencies_ms:
            return 0.0
        data = sorted(self.latencies_ms)
        idx = min(len(data) - 1, int(pct / 100 * len(data)))
        return data[idx]


# --------------------------------------------------------------------------- #
# The gateway itself
# --------------------------------------------------------------------------- #
@dataclass
class Request:
    client_id: str
    api_key: str
    method: str
    path: str
    body: str = ""
    idempotency_key: str | None = None
    priority: int = 5


@dataclass
class Response:
    status: int
    body: dict
    request_id: str
    cached: bool = False
    retry_after: float | None = None


class UpstreamError(Exception):
    pass


class ApiGateway:
    """Order of defences: auth -> idempotency replay -> rate limit -> cache ->
    circuit breaker -> upstream. Cheap rejections happen before expensive work,
    and a cached/idempotent response never burns rate-limit budget twice."""

    def __init__(self, auth: ApiKeyAuth, upstream, cache_ttl: float = 60.0):
        self.auth = auth
        self.upstream = upstream  # callable(Request) -> dict, may raise UpstreamError
        self.limiter = RateLimiter()
        self.cache = ResponseCache(ttl_seconds=cache_ttl)
        self.breaker = CircuitBreaker()
        self.idempotency = IdempotencyStore()
        self.metrics = Metrics()

    def handle(self, req: Request, now: float | None = None) -> Response:
        now = time.monotonic() if now is None else now
        started = time.perf_counter()
        request_id = uuid.uuid4().hex[:12]
        resp = self._handle(req, now, request_id)
        self.metrics.record(resp.status, (time.perf_counter() - started) * 1000)
        return resp

    def _handle(self, req: Request, now: float, request_id: str) -> Response:
        plan = self.auth.authenticate(req.client_id, req.api_key)
        if plan is None:
            return Response(401, {"error": "invalid api key"}, request_id)

        payload_hash = hashlib.sha256(
            f"{req.method} {req.path} {req.body}".encode()
        ).hexdigest()
        if req.idempotency_key:
            prior = self.idempotency.lookup(req.idempotency_key, payload_hash, now)
            if prior == "conflict":
                return Response(409, {"error": "idempotency key reused with different payload"}, request_id)
            if prior is not None:
                return Response(prior.status, prior.body, request_id, cached=True)

        ok, retry_after = self.limiter.check(req.client_id, plan, now)
        if not ok:
            return Response(429, {"error": "rate limited"}, request_id, retry_after=round(retry_after, 3))

        cache_key = f"{req.method} {req.path}"
        if req.method == "GET":
            cached = self.cache.get(cache_key, now)
            if cached is not None:
                return Response(200, cached, request_id, cached=True)

        if not self.breaker.allow(now):
            return Response(503, {"error": "upstream unavailable (circuit open)"}, request_id,
                            retry_after=self.breaker.reset)

        try:
            body = self.upstream(req)
        except UpstreamError:
            self.breaker.record(False, now)
            return Response(502, {"error": "upstream error"}, request_id)
        self.breaker.record(True, now)

        resp = Response(200, body, request_id)
        if req.method == "GET":
            self.cache.put(cache_key, body, now)
        if req.idempotency_key:
            self.idempotency.save(req.idempotency_key, payload_hash, resp, now)
        return resp

    def stats(self) -> dict:
        return {
            "status_counts": dict(sorted(self.metrics.status_counts.items())),
            "p50_ms": round(self.metrics.percentile(50), 4),
            "p95_ms": round(self.metrics.percentile(95), 4),
            "p99_ms": round(self.metrics.percentile(99), 4),
            "cache_hit_rate": round(self.cache.hit_rate, 4),
            "cache_hits": self.cache.hits,
            "cache_misses": self.cache.misses,
            "rate_limited": self.limiter.rejected,
            "breaker_state": self.breaker.state,
            "breaker_trips": self.breaker.trips,
            "breaker_fail_fast": self.breaker.rejected_fast,
            "idempotent_replays": self.idempotency.replays,
            "idempotency_conflicts": self.idempotency.conflicts,
        }
