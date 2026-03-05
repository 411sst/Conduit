# Benchmark Changelog

All benchmarks run on a single Conduit node on a Linux container. Two ceiling numbers are reported: in-memory (raw Go server throughput) and full-stack (with Postgres WAL + Redis). Results on Fly.io free tier may differ.

## 2026-02-25 — Full-stack ceiling test (Postgres + Redis)

**Ceiling: 3,000 msg/sec sustained** (single node, Postgres 16, Redis 7)

This is the throughput ceiling with Conduit's WAL durability guarantees active — every published message is written to Postgres before the response is returned and the node is registered in Redis. This is the honest number that reflects what the system delivers in production configuration.

Ran `sustained.js` at escalating rates (3k, 4.5k, 5k, 6k req/s) for 2 minutes each against Postgres 16 and Redis 7 running locally (not Docker Compose — Docker daemon was unavailable in this environment, so Postgres and Redis were started as native services on the same host).

| Rate | p50 | p95 | p99 < 250ms | Error rate | Dropped iters | Actual throughput |
|------|-----|------|-------------|-----------|---------------|-------------------|
| 3,000/s | 12.3 ms | 68.3 ms | PASS | 0% | 726 | 2,994/s |
| 4,500/s | 18.5 ms | 128.2 ms | PASS | 0% | 6,666 | 4,444/s |
| 5,000/s | 58.8 ms | 266.2 ms | FAIL | 0% | 31,448 | 4,736/s |
| 6,000/s | 83.1 ms | 344.3 ms | FAIL | 0% | 119,940 | 4,996/s |

**Degradation cause:** Postgres write latency. Each publish performs a synchronous INSERT into the messages table and creates delivery records before responding. At 3,000 req/s, the median write latency is 12ms — manageable with concurrent goroutines. At 5,000+, write contention causes p50 to jump to 59ms and p99 crosses 250ms. At 6,000, the system saturates at ~5,000 actual req/s regardless of target rate, with p95 at 344ms.

Confirmed 2,061,227 rows in the Postgres `messages` table and the node registered in Redis (`conduit:node:bench-node`) during the test.

**Ceiling file:** `fullstack-ceiling-2026-02-25.json`

## 2026-02-25 — In-memory ceiling test

**Ceiling: 25,000 msg/sec sustained** (single node, in-memory mode)

Ran `sustained.js` at escalating rates (5k, 10k, 15k, 20k, 25k, 30k, 35k req/s) for 2 minutes each to find where the system breaks down.

| Rate | p50 | p95 | Error rate | Dropped iterations | Actual throughput |
|------|-----|------|-----------|-------------------|-------------------|
| 5,000/s | 0.39 ms | 0.68 ms | 0% | 0 | 5,000/s |
| 10,000/s | 0.40 ms | 0.95 ms | 0% | 0 | 10,000/s |
| 15,000/s | 0.46 ms | 1.09 ms | 0% | 68 | 14,999/s |
| 20,000/s | 0.55 ms | 1.51 ms | 0% | 678 | 19,993/s |
| 25,000/s | 0.61 ms | 4.24 ms | 0% | 4,150 | 24,965/s |
| 30,000/s | 12.68 ms | 56.4 ms | 0% | 162,000 | 28,635/s |
| 35,000/s | 39.48 ms | 104.53 ms | 0% | 861,000 | 27,800/s |

**Degradation cause:** At 30,000 req/s, p50 latency jumps 20x (0.61 ms to 12.68 ms) and p95 jumps 13x (4.24 ms to 56.4 ms). The k6 client can no longer sustain the target rate — 162k iterations are dropped and actual throughput plateaus around 28.6k. At 35k, p95 formally crosses the 100 ms threshold and actual throughput *decreases* to 27.8k due to connection contention.

The bottleneck is Go's `net/http` server goroutine scheduling under extreme concurrency — at 30k+ req/s the server is allocating 2,500+ concurrent goroutines and the scheduler cannot keep up. Error rate stays at 0% throughout; no requests fail, they just slow down.

**Ceiling file:** `ceiling-25000-20260225.json`

## 2026-02-25 — Baseline benchmarks

**sustained.js** — 1,000 req/s for 2 minutes
- 120,001 requests, 0% errors
- p50: 0.45 ms, p95: 0.63 ms, max: 5.14 ms

**node-failure.js** — 500 req/s for 3 minutes with health monitoring
- 90,001 requests, 0% errors
- p50: 0.44 ms, p95: 0.57 ms, max: 5.16 ms
- 180/180 health checks passed

**fanout.js** — 100 msg/sec publish with 50 concurrent WebSocket subscribers
- 12,001 publishes completed, 0% errors, p50: 0.52 ms
- 50 WebSocket connections established and held for 150s
- WebSocket message counting was unreliable in k6 v0.50.0 (ws_messages_received reported 0 despite connections being active). Publish-side throughput is valid; subscriber-side delivery metrics are not.
- **Note:** The script's default `SUBSCRIBERS` env var is set to 1000, but the benchmark was run with `SUBSCRIBERS=50` due to k6 v0.50.0 WebSocket handling limitations. See the comment block in `fanout.js` for details.
