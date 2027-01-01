# ThrottleGate — API Gateway Core

A production-shaped API gateway core in pure Python (standard library only):
the defences that sit in front of a backend service so traffic spikes, retry
storms and upstream outages do not take the service down with them.

**Live demo:** https://codewithshreyasshetty.github.io/throttlegate-api-gateway/

## Problem

A backend that works fine at 10 requests/second falls over at 1,000 — not
because the business logic is wrong, but because nothing in front of it says
"slow down", "you already asked that", "this retry is a duplicate", or "the
downstream is dead, stop hammering it". ThrottleGate implements those four
answers, in the order a real gateway applies them:

```
request ─▶ auth ─▶ idempotency replay ─▶ rate limit ─▶ cache ─▶ circuit breaker ─▶ upstream
           401        replay / 409          429          hit         503 fail-fast     200 / 502
```

Cheap rejections happen before expensive work, and a cached or replayed
response never burns rate-limit budget twice.

## What's inside

| Component | Behaviour |
|---|---|
| **API-key auth** | Keys stored only as SHA-256 hashes, compared with `hmac.compare_digest` (constant time). Plaintext keys never persist. |
| **Token-bucket rate limiter** | Per-client buckets by plan (free 20 burst / 5 rps, pro 200 / 50, internal 5000 / 2000). Rejections return `429` with a computed `Retry-After`. |
| **LRU + TTL response cache** | Bounded size, least-recently-used eviction, TTL expiry, hit/miss accounting. GETs only. |
| **Circuit breaker** | Closed → open after 5 upstream failures (fail fast with `503`) → half-open probe after a reset window → closed on success, re-open on failure. |
| **Idempotency store** | Same key + same payload replays the first response (safe client retries); same key + different payload is a `409` conflict. |
| **Bounded priority queue** | Backpressure for async work: when full, a job is admitted only by shedding a lower-priority queued job; otherwise it is shed itself instead of growing memory without bound. |
| **Metrics** | Per-status counts and p50/p95/p99 gateway latency. |

## Measured results (real run, `python3 src/loadtest.py`)

20,000 requests from 200 clients on mixed plans: skewed hot-path GETs, writes
with idempotency keys (some retried), a burst client hammering one endpoint,
bad API keys, and a simulated upstream outage mid-run.

| Metric | Result |
|---|---|
| Throughput (in-process) | ~139,000 req/s |
| Gateway latency p50 / p95 / p99 | 0.005 / 0.006 / 0.013 ms |
| Cache hit rate | 99.75% (16,462 hits / 41 misses, 40 hot paths) |
| Upstream calls | 1,571 of 20,000 — **92.1% avoided** |
| Rate-limited (`429`) | 908 (the burst client, throttled to its plan) |
| Bad keys rejected (`401`) | 597, none reached the upstream |
| Upstream outage | breaker tripped 4×, 376 requests failed fast (`503`) instead of queueing on a dead service, then recovered to closed via half-open probes |
| Idempotent replays | 86 duplicate writes replayed, 0 double-executions |
| Queue shedding demo | 5,000 jobs offered to a 1,000-slot queue: 2,306 admitted (incl. priority pre-emption), 4,000 shed, memory stayed bounded |

Numbers are from the seeded run in this repo; re-run the load test to reproduce
(throughput varies by machine, the counts are deterministic).

## Run it

```bash
python3 -m unittest discover -s tests -v   # 18 tests
python3 src/loadtest.py                    # load test + metrics JSON
```

No dependencies, no `.env` needed for the demo. In a real deployment, client
API keys are injected from a secret manager — see `.env.example` for the shape,
never commit real keys.

## Design notes

- **Why token bucket over fixed windows?** Fixed windows allow 2× bursts at
  window boundaries; a token bucket smooths refill while still allowing a
  bounded burst, and gives an exact `Retry-After`.
- **Why cache before the breaker?** During an outage, cached GETs can still be
  served — availability from cache is exactly when it matters most.
- **Why shed load instead of queueing forever?** An unbounded queue turns a
  traffic spike into an out-of-memory crash and stale work. Shedding
  low-priority jobs keeps latency predictable for the work that matters.
- **Security:** auth is checked server-side on every request, keys are hashed
  at rest, and error bodies leak no internals.

## Layout

```
src/gateway.py    gateway core (limiter, cache, breaker, queue, idempotency, auth)
src/loadtest.py   seeded mixed-workload load test
tests/            18 unit tests covering every component and the full pipeline
index.html        live demo page with the measured results
```
