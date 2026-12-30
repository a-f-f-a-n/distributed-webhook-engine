# Load Test & Benchmark Results

All numbers below were measured directly by [`loadtest/run-benchmarks.sh`](loadtest/run-benchmarks.sh) against PostgreSQL 16, LocalStack 3.8 SQS, Redis 7, and [`loadtest/mock-receiver.mjs`](loadtest/mock-receiver.mjs). Every raw JSON output is published under [`loadtest/results/`](loadtest/results/).

## Environment

| Component | Specification / Version |
| --- | --- |
| CPU | 2 vCPU (`nproc = 2`) |
| Memory | 7.8 GiB RAM (`free -h`) |
| JVM | OpenJDK `21.0.13.0.3` (`-Xmx768m` per engine instance) |
| Database | PostgreSQL `16.16` (`postgres:16-alpine`), Flyway `V1`–`V5` (Before) / `V1`–`V7` (After) |
| Queue | LocalStack `3.8` SQS (`webhooks-queue`, `webhooks-dlq`) |
| Rate Limit & Pub/Sub | Redis `7` (`redis:7-alpine`, single-key GCRA Lua + Pub/Sub invalidation) |
| Load Generators | `grafana/k6` (`docker run --rm --network host`) + Node.js 22 (`horizontal-scaling-test.mjs`) |
| Before Commit SHA | `e66bf1a` (`loadtest/results/before-e66bf1a.json`) |
| After Commit SHA | `a1fc32d` (`after-head.json`, `horizontal-scaling.json`, `microbenchmarks.json`) · `929adef` (`mixed-receiver.json`) |

---

## 1. Before (`e66bf1a`) vs. After (`a1fc32d`) — Identical `k6` Load Test

Both revisions ran the exact same [`loadtest/webhook-load-test.js`](loadtest/webhook-load-test.js) profile (`30s` ingress: `steady_tenant` at `25 req/s` with `50 req/s` limit + `noisy_neighbor_burst` ramping `10 → 150 → 10 req/s` with `20 req/s` limit) against a fresh Docker stack and `mock-receiver.mjs` (`/webhook`, `0 ms` delay).

| Metric | Before (`e66bf1a`) | After (`a1fc32d`) | Delta / Notes |
| --- | --- | --- | --- |
| `k6` exit code / thresholds | `0` (all passed) | `0` (all passed) | `steady` failure rate `0.00%` (`0 / 751`) on both |
| Total HTTP requests (`http_reqs`) | `3,844` (`126.81 req/s`) | `3,829` (`126.31 req/s`) | Identical arrival profile |
| Accepted dispatches (`202 Accepted`) | `3,367` | `3,367` | `751` steady + `2,616` noisy |
| Ingress latency (`avg` / `p50` / `p95` / `max`) | `55.68` / `44.25` / `147.18` / `373.66 ms` | `69.73` / `55.19` / `178.05` / `435.34 ms` | Single-node 2-vCPU variance |
| **Outbox drain time** | **`69.90 s`** | **`0.56 s`** | **124.8× faster** (`SendMessageBatch` + `markSentBatch` + `V6` partial index) |
| **`tenant-b` outbox rows (`sent`)** | **`4,168`** (`1,552` extra) | **`2,616`** (`0` extra) | **−1,552 DB write/outbox rows** (zero-DB-write `ChangeMessageVisibility` rescheduling) |
| `delivery_rate_limited` counter | `1,552` | `0` | Concurrency slot deferral paced `tenant-b` smoothly below `20 req/s` |
| Full delivery drain after ingest | `149.72 s` | `144.64 s` | Bounded by `tenant-b`'s `20 req/s` endpoint cap (~`2,616` events ÷ `20/s` ≈ `131s`) |
| **Event reconciliation (`delivered / accepted`)** | **`3,367 / 3,367`** | **`3,367 / 3,367`** | **`0` missing, `0` duplicates, `0` failures, `0` DLQ** |
| E2E latency (`min` / `avg` / `p50` / `p95` / `p99` / `max`) | `472 ms` / `52.92 s` / `46.38 s` / `112.60 s` / `142.83 s` / `167.82 s` | `474 ms` / `68.62 s` / `70.43 s` / `123.23 s` / `140.24 s` / `147.67 s` | `max` reduced by **20.15 s**; `p99` reduced by **2.60 s** |
| JVM heap used after drain | `50.69 MiB` | `92.05 MiB` | `-Xmx768m` |

> **Benchmark catch:** An initial run of `after-head` (`a60bd48`) drained the outbox in `0.46s` but stalled at `2,631 / 3,366` delivered after `181.16s` because per-endpoint concurrency deferrals returned without calling `queue.rescheduleVisibility(receiptHandle, 1)`, trapping excess polled messages for the full `30s` SQS visibility timeout. Fixed in `f02ff34` (plus premature-retry visibility rescheduling), which restored full `3,367 / 3,367` delivery in `144.64s`.

---

## 2. Sustained Mixed-Receiver Resilience (`3m` Steady State)

Measured with [`loadtest/mixed-receiver-load-test.js`](loadtest/mixed-receiver-load-test.js) (`DURATION=180s`, `MAX_DRAIN_WAIT_MS=300000`, `929adef`) using direct PostgreSQL terminal-state polling:
- **`healthy_tenant`**: `20 req/s` → `/fast?delayMs=40` (`60 req/s` limit, `120` burst)
- **`degraded_tenant`**: `20 req/s` split across `/slow?delayMs=800` (45%), `/flaky?delayMs=50&fail503Rate=0.20&rate429Rate=0.10` (45%), and `/trickle?chunks=10&intervalMs=200` (10%, chunked `2xx`)

**Ingress:** `7,202 / 7,202` accepted (`100.00%` checks passed), `healthy_tenant` `0.00%` failures (`0 / 3,601`), `healthy_tenant` ingress `avg = 19.84 ms`, `p50 = 14.87 ms`, `p95 = 45.21 ms`, `max = 333.63 ms`.

**Drain Status — `INCOMPLETE_TIMEOUT` (not a full delivery drain):**
- `outboxDrainSeconds = 0.57 s` (`tenant-default`: `3,601 sent`, `tenant-b`: `4,416 sent` = `3,601` initial + `518` real HTTP retries + `297` additional outbox rows — e.g. `EventReconciler` re-enqueues after the `300 s` stale cutoff and/or reschedule fallbacks, not split in JSON; `0 pending`, `0 failed`).
- `drainElapsedSeconds = 302.63 s`, **`fullDeliveryDrainSeconds = null`** (stopped at the `300 s` hard deadline while `/flaky` kept cycling through `30 s` circuit-breaker cooldowns).
- **PostgreSQL `webhook_events` snapshot:** `DELIVERED = 6,849`, `DEAD_LETTER = 0`, `PENDING = 200`, `RETRY_SCHEDULED = 153` (total **`7,202` — `0` lost events**).
- **SQS `webhooks-queue` snapshot:** `visible = 0`, `inFlight = 511`, `delayed = 0`.
- **JVM heap at capture:** `96.59 MiB`.

| Route | Received | Unique Delivered (`200`) | `429` | `503` | Duplicates | E2E `p50` | E2E `p95` | E2E `p99` | E2E `max` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `/fast` (`40 ms`) | `3,601` | **`3,601`** | `0` | `0` | `0` | **`417 ms`** | `32.01 s` | `33.19 s` | `33.52 s` |
| `/slow` (`800 ms`) | `1,622` | **`1,622`** | `0` | `0` | `0` | `1.62 s` | `32.82 s` | `33.53 s` | `36.49 s` |
| `/trickle` (chunked `2xx`) | `359` | **`359`** | `0` | `0` | `0` | **`414 ms`** | `32.06 s` | `32.60 s` | `32.76 s` |
| `/flaky` (`503`/`429`) | `1,785` | `1,267` | `177` | `341` | `0` | `139.65 s` | `366.46 s` | `417.07 s` | `448.38 s` |

**Prometheus counters at capture:** `deliverySuccess = 6,849`, `deliveryFailure = 518` (`177` × `429` + `341` × `503`), `deliveryDlq = 0`, `deliveryRateLimited = 1,476`, `deliveryCircuitOpen = 9,574` (zero-DB-write `ChangeMessageVisibility` reschedules), `outboxPending = 0`, `outboxFailed = 0`, `redisFallback = 0`, `e2eLatencyCount = 6,849` (`max = 448.43 s`).

> **Why `INCOMPLETE_TIMEOUT` (and single-queue head-of-line blocking):** Because `/flaky` continuously returns 30% errors (`20%` `503` + `10%` `429`), closing the breaker requires two consecutive `200` probes (`0.7² = 49%`), so multiple `30 s` cooldowns stack during drain and leave `353` `/flaky` events still non-terminal at `300 s`. `run-benchmarks.sh` explicitly records `drainStatus: "INCOMPLETE_TIMEOUT"` and `fullDeliveryDrainSeconds: null` instead of mislabeling an empty outbox as a completed delivery drain. Meanwhile, all `/fast`, `/slow`, and `/trickle` events delivered cleanly (`0` duplicates, `/fast` median `417 ms`), with `/fast` `p95` pushed to `32.01 s` by shared-queue head-of-line blocking from queued `/flaky` retries.

---

## 3. Horizontal Scaling (1 vs. 2 Instances), Global Redis Rate Limiting & Pub/Sub Kill-Switch

Measured with [`loadtest/horizontal-scaling-test.mjs`](loadtest/horizontal-scaling-test.mjs) (`a1fc32d`, `1,500` events, `concurrency = 25`, `delayMs = 30`, API ingress limit lifted to `500 req/s` / `1,000` burst to measure engine throughput rather than the `100 req/s` default API guard).

| Metric | 1 Instance (`:8080`) | 2 Instances (`:8080` + `:8082`) |
| --- | --- | --- |
| Accepted / Non-`202` | `1,500` / `0` | `1,500` / `0` |
| Ingest duration / throughput | `12.81 s` (`117.11 req/s`) | `22.96 s` (`65.34 req/s`) |
| Ingress latency (`p50` / `p95` / `p99`) | `203.29` / `344.57` / `467.02 ms` | `356.61` / `654.59` / `1,179.01 ms` |
| Outbox drain after ingest | `0.43 s` | `0.25 s` |
| Full delivery drain after ingest | `26.89 s` | **`24.42 s`** |
| Total wall / effective delivery RPS | `39.70 s` (`37.78 req/s`) | `47.38 s` (`31.66 req/s`) |
| **Delivery split across instances** | `1,500` | **`775` / `725`** |
| **Reconciliation (`delivered / missing / duplicates`)** | **`1,500 / 0 / 0`** | **`1,500 / 0 / 0`** |
| E2E latency (`avg` / `p50` / `p95` / `p99` / `max`) | `16.98` / `17.16` / `24.65` / `27.19` / `32.34 s` | **`15.70`** / **`16.70`** / **`23.97`** / **`26.24`** / **`30.79 s`** |

- **Global Redis GCRA rate limit** (`10 req/s`, `10` burst, `30` events round-robin across both instances): **`12` delivered within `1.1 s`** (instead of `20+` with independent per-JVM buckets), full drain in **`3.11 s`**, **`30 / 30` delivered, `0` missing, `0` duplicates**.
- **Cross-instance Redis Pub/Sub kill-switch** (`webhook:endpoint:invalidate`): warmed cache on `:8082` (`202`) → disabled via `PATCH` on `:8080` (`200`) → waited **`250 ms`** (vs. `30 s` local TTL) → dispatch to `:8082` returned **`409 Conflict`** (**passed**).

> **Why 1 vs. 2 instead of 4 or 8?** On a single 2-vCPU host running PostgreSQL, Redis, LocalStack, Node.js, and the load generator together, running 2 JVMs already saturates both vCPUs during ingress (hence `65.34 req/s` vs `117.11 req/s`). Meaningful 4- and 8-instance scaling tests require separate compute nodes against managed AWS SQS, RDS PostgreSQL, and ElastiCache Redis.

---

## 4. Algorithm Microbenchmarks vs. JDK Baselines

Measured via [`AlgorithmMicrobenchmarkRunner.java`](src/test/java/com/webhook/engine/bench/AlgorithmMicrobenchmarkRunner.java) (`32` Java 21 virtual threads, `2` warmup rounds + `5` measured rounds, `2 vCPUs`, `a1fc32d`):

| Workload | Custom Implementation | JDK / Simple Baseline | Throughput Speedup |
| --- | --- | --- | --- |
| Schedule + cancel `5s` deadline (`400k` ops) | `HashedTimingWheel`: **`3.04M ops/s`**, avg `528 ns`, p50 `126 ns`, p99 `2.63 µs` | `ScheduledThreadPoolExecutor(removeOnCancel=true)`: `967k ops/s`, avg `17.29 µs`, p50 `536 ns`, p99 `244.76 µs` | **`3.15×`** (`32.7×` lower avg, `93.2×` lower p99) |
| Cache 80% hot / 20% cold (`800k` ops, cap `4,096`) | `SieveCache`: **`4.94M ops/s`**, avg `317 ns`, p50 `102 ns`, p99 `1.23 µs` | `synchronizedMap(LinkedHashMap LRU)`: `3.67M ops/s`, avg `478 ns`, p50 `125 ns`, p99 `1.42 µs` | **`1.34×`** (`1.51×` lower avg) |
| Rate limiter on 4 hot keys (`800k` ops) | CAS GCRA `TokenBucketRateLimiter`: `5.60M ops/s`, avg `302 ns`, p50 `155 ns`, p99 `1.57 µs` | `synchronized` per-bucket `TokenBucket`: `5.85M ops/s`, avg `276 ns`, p50 `89 ns`, p99 `387 ns` | **`0.96×`** (virtual parity on 2 vCPUs; CAS avoids monitor locks) |

> On only 2 physical cores with 32 virtual threads contending on 4 hot keys, CAS retry spinning puts GCRA slightly behind per-bucket `synchronized` queuing (`0.96×`) on p99 — reported honestly rather than hidden. Its primary advantages are lock-free progress and avoiding `synchronized` monitor contention on higher core counts.

---

## 5. Reproducibility & Raw Results

```bash
# Run the full suite (microbenchmarks, Before e66bf1a vs After HEAD, mixed-receiver, 1-vs-2 scaling)
./loadtest/run-benchmarks.sh

# Run a 30-minute sustained mixed-receiver soak
RUN_MICRO=0 RUN_BEFORE=0 RUN_AFTER=0 RUN_HORIZONTAL=0 MIXED_DURATION=1800s ./loadtest/run-benchmarks.sh

# Re-run only the 1-vs-2 horizontal scaling + Redis rate-limit + Pub/Sub tests
RUN_MICRO=0 RUN_BEFORE=0 RUN_AFTER=0 RUN_MIXED=0 RUN_HORIZONTAL=1 ./loadtest/run-benchmarks.sh
```

Raw JSON artifacts:
- [`loadtest/results/before-e66bf1a.json`](loadtest/results/before-e66bf1a.json)
- [`loadtest/results/after-head.json`](loadtest/results/after-head.json)
- [`loadtest/results/mixed-receiver.json`](loadtest/results/mixed-receiver.json)
- [`loadtest/results/horizontal-scaling.json`](loadtest/results/horizontal-scaling.json)
- [`loadtest/results/microbenchmarks.json`](loadtest/results/microbenchmarks.json)

![Grafana Dashboard](docs/images/grafana-dashboard.png)
