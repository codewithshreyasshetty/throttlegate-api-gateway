"""Load test ThrottleGate with a realistic mixed workload and print real numbers.

Workload: many clients on free/pro plans, hot GET paths (cacheable), writes with
idempotency keys (some retried), a burst client that should be throttled, bad
keys that should 401, and an upstream outage window that should trip the
circuit breaker and then recover through half-open probing.
"""
from __future__ import annotations

import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from gateway import ApiGateway, ApiKeyAuth, BoundedPriorityQueue, Request, UpstreamError  # noqa: E402


def run(total: int = 20000, seed: int = 42) -> dict:
    rng = random.Random(seed)
    clients = {f"client-{i}": ("pro" if i % 5 == 0 else "free", f"key-{i}-demo") for i in range(200)}
    clients["burst-bot"] = ("free", "key-burst-demo")
    auth = ApiKeyAuth(clients)

    state = {"calls": 0, "outage_until_call": None}

    def upstream(req: Request) -> dict:
        state["calls"] += 1
        if state["outage_until_call"] and state["calls"] <= state["outage_until_call"]:
            raise UpstreamError("simulated outage")
        return {"path": req.path, "echo": req.body[:32], "served_by": "upstream"}

    gw = ApiGateway(auth, upstream)
    gw.breaker.reset = 1.0  # short reset so recovery is visible in the simulated window
    hot_paths = [f"/v1/products/{i}" for i in range(40)]
    now = 1000.0
    started = time.perf_counter()

    for i in range(total):
        now += 0.001  # simulated clock: 1000 req/s offered load
        if i == total // 2:
            state["outage_until_call"] = state["calls"] + 8  # outage window
        roll = rng.random()
        if roll < 0.05:  # burst bot hammering one endpoint
            req = Request("burst-bot", "key-burst-demo", "GET", "/v1/search?q=shoes")
        elif roll < 0.08:  # bad keys
            cid = f"client-{rng.randrange(200)}"
            req = Request(cid, "wrong-key", "GET", rng.choice(hot_paths))
        elif roll < 0.18:  # writes, half of them retries of the previous key
            cid = f"client-{rng.randrange(200)}"
            key_no = i // 2 if rng.random() < 0.5 else i
            req = Request(cid, clients[cid][1], "POST", "/v1/orders",
                          body=f"order-{key_no}", idempotency_key=f"idem-{key_no}")
        else:  # normal reads, skewed to hot paths
            cid = f"client-{rng.randrange(200)}"
            path = hot_paths[int(rng.paretovariate(1.5)) % len(hot_paths)]
            req = Request(cid, clients[cid][1], "GET", path)
        gw.handle(req, now=now)

    elapsed = time.perf_counter() - started
    stats = gw.stats()
    stats.update({
        "requests": total,
        "upstream_calls": state["calls"],
        "upstream_calls_avoided_pct": round(100 * (1 - state["calls"] / total), 1),
        "wall_seconds": round(elapsed, 3),
        "throughput_req_per_sec": round(total / elapsed),
    })

    # Queue shedding demo: 5000 jobs into a 1000-slot queue, mixed priorities.
    queue = BoundedPriorityQueue(capacity=1000)
    for i in range(5000):
        queue.push(rng.choice([1, 3, 5, 8, 10]), f"job-{i}")
    stats["queue"] = {"offered": 5000, "queued": len(queue),
                      "admitted": queue.admitted, "shed": queue.shed}
    return stats


if __name__ == "__main__":
    import json
    print(json.dumps(run(), indent=2))
