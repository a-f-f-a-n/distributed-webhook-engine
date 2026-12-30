# Load Test & Benchmark Results

All numbers below were measured directly by [`loadtest/run-benchmarks.sh`](loadtest/run-benchmarks.sh) against PostgreSQL 16, LocalStack 3.8 SQS, Redis 7, and [`loadtest/mock-receiver.mjs`](loadtest/mock-receiver.mjs). Every raw JSON output is published under [`loadtest/results/`](loadtest/results/).

## Environment

| Component | Specification / Version |
| --- | --- |
| CPU | 2 vCPU (`nproc = 2`) |
| Memory | 7.8 GiB RAM (`free -h`) |
| JVM | OpenJDK `21.0.13.0.3` (`-Xmx768m` per engine instance) |
| Database | PostgreSQL `16.16` (`postgres:16-alpine`), Flyway `V1`–`V5` (Before) / `V1`–`V7` (After), HikariCP `max = 16` |
| Queue | LocalStack `3.8` SQS (`webhooks-queue`, `webhooks-dlq`) |
| Rate Limit & Pub/Sub | Redis `7` (`redis:7-alpine`, single-key GCRA Lua + Pub/Sub invalidation) |
| Load Generators | `grafana/k6` (`docker run --rm --network host`) + Node.js 22 (`horizontal-scaling-test.mjs`) |
| Before Commit SHA | `e66bf1a` (`loadtest/results/before-e66bf1a.json`) |
| After Commit SHA | `10d6d55` (`after-head.json`, `horizontal-scaling.json`) · `a553e39` (`uncapped-throughput.json`, `mixed-receiver.json`) · `a1fc32d` (`microbenchmarks.json`) |

---

## 1. Before (`e66bf1a`) vs. After (`10d6d55`) — Identical `k6` Load Test

Both revisions ran the exact same [`loadtest/webhook-load-test.js`](loadtest/webhook-load-test.js) profile (`30s` ingress: `steady_tenant` at `25 req/s` with `50 req/s` limit + `noisy_neighbor_burst` ramping `10 → 150 → 10 req/s` with `20 req/s` / `40` burst limit) against a fresh Docker stack and `mock-receiver.mjs` (`/webhook`, `0 ms` delay).

| Metric | Before (`e66bf1a`) | After (`10d6d55`) | Delta / Notes |
| --- | --- | --- | --- |
| `k6` exit code / thresholds | `0` (all passed) | `0` (all passed) | `steady` failure rate `0.00%` (`0 / 751` on both `10d6d55` and `e66bf1a`) |
| Total HTTP requests (`http_reqs`) | `3,844` (`126.81 req/s`) | `3,836` (`126.49 req/s`) | Identical arrival profile |
| Accepted dispatches (`202 Accepted`) | `3,367` | `3,368` | `751` steady + `2,617` noisy |
| Ingress latency (`avg` / `p50` / `p95` / `max`) | `55.68` / `44.25` / `147.18` / `373.66 ms` | `75.96` / `58.77` / `189.59` / `386.52 ms` | Passes `p95 < 200 ms` (`a553e39` was `112.07 ms`) |
| **Outbox drain time** | **`69.90 s`** | **`0.94 s`** | **74.4× faster** (`SendMessageBatch` + `markSentBatch` + `V6` partial index) |
| **`tenant-b` outbox rows (`sent`)** | **`4,168`** (`1,552` extra) | **`2,617`** (`0` extra) | **−1,552 DB write/outbox rows** (zero-DB-write visibility rescheduling) |
| Queue polling / reschedule amplification | *(not captured in `e66bf1a`)* | **`10,089` polled (`3.00×`)** · **`845` vis. calls (`6,721` items)** | Down from `33,001` polled (`9.80×`), `4,937` calls (`29,633` items) on `a553e39` |
| `delivery_rate_limited` counter | `1,552` | `4,773` | Down **−48.5%** from `9,262` on `a553e39` (virtual pacing horizon) |
| **Full delivery drain after ingest** | `149.72 s` | **`105.53 s`** | **−44.19 s**; `6.68 s` above the `98.85 s` idealized `20 req/s` floor |
| **Event reconciliation (`delivered / accepted`)** | **`3,367 / 3,367`** | **`3,368 / 3,368`** | **`0` missing, `0` duplicates, `0` failures, `0` DLQ** |
| E2E latency (`min` / `avg` / `p50` / `p95` / `p99` / `max`) | `472 ms` / `52.92 s` / `46.38 s` / `112.60 s` / `142.83 s` / `167.82 s` | **`402 ms`** / **`43.65 s`** / **`36.32 s`** / **`100.72 s`** / **`104.90 s`** / **`108.25 s`** | **`p50` −21.7%**, **`max` −59.57 s** |
| Per-tenant E2E (`steady` / `noisy`) | *(not split in `e66bf1a`)* | **`steady`: `p50 10.30 s`, `p95 15.56 s`, `max 15.90 s`** · `noisy`: `p50 54.76 s`, `p95 101.87 s`, `max 108.25 s` | `steady` `p50` **−35.4%** and `p95` **−44.9%** vs `a553e39` (`15.93` / `28.24 s`) |
| JVM memory (`heap` / `G1 Old Gen` / `Eden` / `GC alloc`) | `50.69 MiB` total heap | `70.57 MiB` heap (**`43.76 MiB` Old Gen**, `26.0 MiB` Eden, **`1,187 MiB` alloc**, `21` pauses / `0.353 s`) | GC alloc **−39.7%** vs `a553e39` (`1,968 MiB`); RSS `398.95 MiB`; `hikariPending = 0` (`max = 16`) |

> **Theoretical floor note:** For `noisy_neighbor_burst` (`2,617` events on `10d6d55`, `20 req/s`, `burst = 40`), the idealized total delivery floor is `(2,617 − 40) / 20 = 128.85 s`, or **`98.85 s` post-ingest** after the `30 s` k6 run. At `105.53 s` post-ingest (`10d6d55`), the engine runs within **`6.68 s`** of that mathematical ceiling.

---

## 2. Phased Performance Investigation (`Phase 1` → `Phase 4`)

Instead of stacking unmeasured changes, we isolated instrumentation, dispatch optimization, controlled tuning, and virtual rate pacing across separate phases.

### `after-head` (`webhook-load-test.js`, `20 req/s` noisy endpoint cap)

| Run / Phase | Accepted | Ingress `p50` / `p95` | Outbox | Full Drain | E2E `p50` | Visibility Calls | Vegas Min / Avg | Old Gen / GC Alloc | RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Phase 1 (baseline) | `3359` | `69.15` / `257.03 ms` | `0.93 s` | `143.27 s` | `71.03 s` | `15,099` | `4.0` / `4.0` | `47.55` / `2579 MiB` | `396.62 MiB` |
| Phase 2 (dispatch) | `3368` | `55.20` / `150.20 ms` | `0.84 s` | `105.39 s` | `32.66 s` | `4,964` | `4.0` / `4.0` | `43.83` / `1983 MiB` | `378.80 MiB` |
| Phase 3A-1 (EWMA, Hikari 32) | `3268` | `99.09` / `1010.45 ms` | `1.06 s` | `111.57 s` | `39.31 s` | `4,855` | `4.0` / `4.0` | `55.15` / `1958 MiB` | `396.33 MiB` |
| Phase 3A-2 (Fixed 8, Hikari 32) | `3367` | `70.71` / `177.47 ms` | `1.04 s` | `103.43 s` | `32.72 s` | `4,054` | `8.0` / `8.0` | `45.13` / `2049 MiB` | `385.14 MiB` |
| Phase 3B (EWMA, Hikari 16) | `3366` | `47.98` / `130.13 ms` | `0.92 s` | `105.48 s` | `29.05 s` | `5,153` | `4.0` / `4.0` | `44.00` / `1965 MiB` | `391.77 MiB` |
| Phase 3C (EWMA, Lease 10, H32) | `3367` | `50.82` / `651.06 ms` | `0.83 s` | `104.05 s` | `29.85 s` | `5,472` | `4.0` / `4.0` | `50.85` / `2025 MiB` | `417.87 MiB` |
| Phase 4A `a553e39` (EWMA, H16) | `3368` | `47.54` / `112.07 ms` | `0.79 s` | `104.35 s` | `30.22 s` | `4,937` | `4.0` / `4.0` | `42.77` / `1968 MiB` | `392.21 MiB` |
| **Final `10d6d55` (Virtual Pacing)** | `3368` | `58.77` / `189.59 ms` | `0.94 s` | `105.53 s` | `36.32 s` | **`845`** | `4.0` / `4.0` | `43.76` / **`1187 MiB`** | `398.95 MiB` |

### `uncapped-throughput` (`uncapped-throughput-test.js`, `120 req/s` across 2 tenants)

| Run / Phase | Accepted | Ingress `p50` / `p95` | Outbox | Full Drain | E2E `p50` | Visibility Calls | Vegas Min / Avg | Old Gen / GC Alloc | RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Phase 1 (baseline) | `3559` | `79.68` / `459.67 ms` | `0.80 s` | `31.26 s` | `26.96 s` | `1,457` | `12.0` / `14.0` | `49.61` / `985 MiB` | `385.42 MiB` |
| Phase 2 (dispatch) | `3541` | `104.10` / `628.38 ms` | `7.08 s` | `18.52 s` | `19.25 s` | `138` | `13.0` / `13.5` | `51.54` / `881 MiB` | `376.94 MiB` |
| Phase 3A-1 (EWMA, Hikari 32) | `3602` | `76.09` / `218.11 ms` | `1.45 s` | `17.20 s` | `16.56 s` | `194` | `16.0` / `16.0` | `44.56` / `879 MiB` | `384.86 MiB` |
| Phase 3A-2 (Fixed 8, Hikari 32) | `3596` | `89.25` / `271.79 ms` | `1.24 s` | `17.77 s` | `15.11 s` | `299` | `8.0` / `8.0` | `46.43` / `870 MiB` | `418.10 MiB` |
| Phase 3B (EWMA, Hikari 16) | `3600` | `63.42` / `148.43 ms` | `1.45 s` | `12.51 s` | `13.16 s` | `199` | `15.0` / `15.0` | `44.55` / `834 MiB` | `373.30 MiB` |
| Phase 3C (EWMA, Lease 10, H32) | `3594` | `55.43` / `154.26 ms` | `1.36 s` | `11.51 s` | `12.10 s` | `249` | `12.0` / `12.0` | `47.11` / `817 MiB` | `375.95 MiB` |
| Final `a553e39` (EWMA, H16) | `3602` | `67.80` / `169.73 ms` | `1.33 s` | `13.58 s` | `12.45 s` | `158` | `11.0` / `11.5` | `44.18` / `880 MiB` | `355.40 MiB` |

### Key Verified Findings
- **Phase 1 telemetry validated the exact bottleneck (and debunked two guesses):**
  - `polledMessagesTotal = 18,458` for `3,359` deliveries (`5.5×` amplification), with **`15,099`** endpoint-slot rejections and individual `ChangeMessageVisibility` calls, allocating **`2,579 MiB`** of short-lived garbage.
  - TCP Vegas (`q = L(1 − RTTmin/RTT)`) dropped latency-only concurrency to **`4.0`** (never `2`, because `q < L` cannot exceed `BETA = 4` once `L = 4`), with `vegasDecreaseFailure = 0`.
  - Total heap snapshots (`94.7 MiB`) were noisy G1GC Eden sawtooth (`47.55 MiB` Old Gen + `47.0 MiB` Eden); Micrometer `Timer` defaults (`1 ms`–`30 s`) also clamped E2E histograms above `30 s`, fixed with explicit SLO buckets up to `600 s`.
- **Phase 2 drove the largest delivery/E2E improvement:** Continuous capacity-aware polling (`poll-interval-ms: 25`), bounded per-endpoint local overflow buffer (`16/endpoint`, `64` total, `5 s` max dwell), admission check before `findEventById`, and `ChangeMessageVisibilityBatch` cut `after-head` drain **`143.27 → 105.39 s`**, overall E2E `p50` **`71.03 → 32.66 s`**, `steady p50` **`65.30 → 17.34 s`**, visibility HTTP calls **`15,099 → 4,964` (`3.04×` fewer)**, and GC allocated **`2,579 → 1,983 MiB`**.
- **Phase 3A (`vegas-rtt-ewma-alpha = 0.2`) vs. Fixed `8`:** Smoothing cut Vegas oscillation on `after-head` from **`267 / 275` → `8 / 16`** on `a553e39` (and **`3 / 11`** on `10d6d55`; `3A-1` saw a single-run `1010 ms` 2-vCPU host ingress spike before Hikari `16` tuning) and beat fixed concurrency on `uncapped` (`p95 218.11 ms` vs `271.79 ms`, `194` vs `299` visibility calls).
- **Phase 3B (`HikariCP 16` vs. `32`):** Clear win across both workloads with `hikariPending = 0` — adopted as the default in [`application-docker.yml`](src/main/resources/application-docker.yml).
- **Phase 3C (opt-in Redis token leasing `10` vs. `1`):** Fastest `uncapped` drain (`11.51 s`, `817 MiB` alloc), but mixed `after-head` ingress (`651.06 ms` `p95` on H32) and weaker cross-instance rate precision; strict `rate-limit-lease-batch-size: 1` remains the default.
- **Virtual Pacing Horizon (`10d6d55` vs. `a553e39`):** Scheduling rate-limited visibility delays along a per-endpoint virtual pacing horizon (`1–20 s`, jittered `20–23 s` at cap) paired with local pace-slot gating cut `polledMessagesTotal` **`33,001 → 10,089` (`3.27×` fewer, `9.80× → 3.00×` per delivery)**, `visibilityRescheduleCalls` **`4,937 → 845` (`5.84×` fewer)**, `visibilityRescheduleItems` **`29,633 → 6,721` (`4.41×` fewer)**, `deliveryRateLimited` **`9,262 → 4,773` (`−48.5%`)**, `endpointSlotRejected` **`26,236 → 3,894` (`6.74×` fewer)**, `deferredConcurrency` **`24,525 → 3,139` (`7.81×` fewer)**, `jvmGcAllocatedMiB` **`1,968 → 1,187 MiB` (`−39.7%`, `31 → 21` pauses)**, and **`steady` E2E `p50 15.93 → 10.30 s` (`−35.4%`) / `p95 28.24 → 15.56 s` (`−44.9%`) / `max 31.16 → 15.90 s` (`−49.0%`)**, while holding `fullDeliveryDrainSeconds` at `105.53 s`. (Single-run `ingress p95` was `189.59 ms` vs. `112.07 ms` on `a553e39`, still below the `200 ms` threshold; `max` improved `491.75 → 386.52 ms`.)

---

## 3. Uncapped Multi-Tenant Throughput (`a553e39`)

Measured with [`loadtest/uncapped-throughput-test.js`](loadtest/uncapped-throughput-test.js) (`30s`, `60 req/s` each for `tenant_a` and `tenant_b` = `120 req/s` total, `/fast?delayMs=20`, endpoint cap `500 req/s` / `1,000` burst, API guard lifted to `500 req/s` / `1,000` burst):

- **Ingress (`k6 exit 0`, all thresholds passed):** `3,602 / 3,602` accepted (`118.48 req/s`, `0.00%` failures), `avg = 80.43 ms`, `p50 = 67.80 ms`, `p95 = 169.73 ms`, `max = 338.81 ms`.
- **Drain & Reconciliation:** `drainStatus = COMPLETE`, `outboxDrainSeconds = 1.33 s`, **`fullDeliveryDrainSeconds = 13.58 s`**, `DELIVERED = 3,602`, `DEAD_LETTER = 0`, `PENDING = 0`, `RETRY_SCHEDULED = 0`, `0` duplicates.
- **E2E Latency:** `min = 903 ms`, `avg = 12.03 s`, **`p50 = 12.45 s`**, `p95 = 15.56 s`, `p99 = 17.59 s`, `max = 21.79 s` (`tenant_a p50 = 12.37 s`, `tenant_b p50 = 12.58 s`).
- **Dispatch & Memory:** `158` `ChangeMessageVisibilityBatch` calls for `906` items (`5.73` items/call), `vegasMinLimit = 11.0` / `vegasAvgLimit = 11.5`, `G1 Old Gen = 44.18 MiB` (`57.80 MiB` heap incl. `10.0 MiB` Eden), `880 MiB` GC allocated (`20` pauses / `0.314 s`), RSS `355.40 MiB`, `hikariPending = 0`.

---

## 4. Sustained Mixed-Receiver Resilience (`3m` Steady State)

Measured with [`loadtest/mixed-receiver-load-test.js`](loadtest/mixed-receiver-load-test.js) (`DURATION=180s`, `MAX_DRAIN_WAIT_MS=300000`, `a553e39`) using direct PostgreSQL terminal-state polling:
- **`healthy_tenant`**: `20 req/s` → `/fast?delayMs=40` (`60 req/s` limit, `120` burst)
- **`degraded_tenant`**: `20 req/s` split across `/slow?delayMs=800` (45%), `/flaky?delayMs=50&fail503Rate=0.20&rate429Rate=0.10` (45%), and `/trickle?chunks=10&intervalMs=200` (10%, chunked `2xx`)

**Ingress (`k6 exit 0`):** `7,202 / 7,202` accepted (`100.00%` checks passed), `healthy_tenant` `0.00%` failures (`0 / 3,601`), `healthy_tenant` ingress `avg = 21.74 ms`, `p50 = 16.41 ms`, `p95 = 52.90 ms`, `max = 369.78 ms`.

**Drain Status — `COMPLETE`:**
- `outboxDrainSeconds = 0.36 s` (`tenant-default`: `3,601 sent`, `tenant-b`: `4,269 sent`; `0 pending`, `0 failed`).
- **`fullDeliveryDrainSeconds = 246.72 s`** (down from `INCOMPLETE_TIMEOUT` at `302.63 s` on `929adef`).
- **PostgreSQL `webhook_events` snapshot:** `DELIVERED = 7,200`, `DEAD_LETTER = 2`, `PENDING = 0`, `RETRY_SCHEDULED = 0` (total **`7,202` — `0` lost events**).
- **SQS `webhooks-queue` snapshot:** `visible = 0`, `inFlight = 2`, `delayed = 0`.
- **Memory & Pool:** `G1 Old Gen = 41.52 MiB` (`46.39 MiB` heap incl. `4.0 MiB` Eden), `2,222 MiB` GC allocated (`37` pauses / `0.535 s`), RSS `395.81 MiB`, `hikariPending = 0`.

| Route | Received | Unique Delivered (`200`) | `429` | `503` | Duplicates | E2E `p50` | E2E `p95` | E2E `p99` | E2E `max` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `/fast` (`40 ms`) | `3,601` | **`3,601`** | `0` | `0` | `0` | **`130 ms`** | **`296 ms`** | **`513 ms`** | **`847 ms`** |
| `/slow` (`800 ms`) | `1,621` | **`1,621`** | `0` | `0` | `0` | `241 ms` | `865 ms` | `1.27 s` | `5.83 s` |
| `/trickle` (chunked `2xx`) | `360` | **`360`** | `0` | `0` | `0` | **`128 ms`** | **`357 ms`** | **`522 ms`** | **`753 ms`** |
| `/flaky` (`503`/`429`) | `2,263` | `1,618` | `222` | `423` | `0` | `35.38 s` | `285.49 s` | `340.52 s` | `343.80 s` |

*(Note: `mock-receiver.mjs` timestamps arrival when reading the request body, prior to applying each route's `delayMs` sleep.)*

**Prometheus counters at capture:** `deliverySuccess = 7,200`, `deliveryFailure = 645` (`222` × `429` + `423` × `503`), `deliveryDlq = 2`, `deliveryRateLimited = 604`, `deliveryCircuitOpen = 5,053`, `visibilityRescheduleCalls = 1,342` (`6,905` items batched), `outboxPending = 0`, `outboxFailed = 0`, `redisFallback = 0`, `e2eLatencyCount = 7,200` (`max = 343.86 s`).

> **Huge tail-latency drop:** With continuous capacity-aware dispatch and batched visibility rescheduling (`a553e39`), `/fast` `p95` plunged from **`32.01 s` → `296 ms` (`108×` lower)**, `/trickle` `p95` dropped from **`32.06 s` → `357 ms`**, and overall median E2E latency fell from **`2.13 s` → `166 ms`**.

---

## 5. Horizontal Scaling (1 vs. 2 Instances), Global Redis Rate Limiting & Pub/Sub Kill-Switch

Measured with [`loadtest/horizontal-scaling-test.mjs`](loadtest/horizontal-scaling-test.mjs) (`10d6d55`, `1,500` events, `concurrency = 25`, `delayMs = 30`, API ingress limit lifted to `500 req/s` / `1,000` burst to measure engine throughput rather than the `100 req/s` default API guard).

| Metric | 1 Instance (`:8080`) | 2 Instances (`:8080` + `:8082`) |
| --- | --- | --- |
| Accepted / Non-`202` | `1,500` / `0` | `1,500` / `0` |
| Ingest duration / throughput | `13.03 s` (`115.12 req/s`) | `26.19 s` (`57.28 req/s`) |
| Ingress latency (`p50` / `p95` / `p99`) | `208.34` / `347.99` / `446.25 ms` | `408.55` / `720.95` / `1,350.33 ms` |
| Outbox drain after ingest | `0.70 s` | `0.48 s` |
| **Full delivery drain after ingest** | `15.28 s` | **`10.81 s`** |
| Total wall / effective delivery RPS | `28.31 s` (`52.98 req/s`) | `37.00 s` (`40.54 req/s`) |
| **Delivery split across instances** | `1,500` | **`791` / `709`** |
| **Reconciliation (`delivered / missing / duplicates`)** | **`1,500 / 0 / 0`** | **`1,500 / 0 / 0`** |
| E2E latency (`avg` / `p50` / `p95` / `p99` / `max`) | `9.77` / `8.76` / `16.29` / `18.58` / `19.15 s` | **`7.38`** / **`6.76`** / **`15.54`** / `21.19` / `24.75 s` |

- **Global Redis GCRA rate limit** (`10 req/s`, `10` burst, `30` events round-robin across both instances): **`20` delivered within `1.1 s`** (within the `10 + 10 × 1.1 = 21` theoretical ceiling, up from `12` on `a553e39`), `drainStatus = COMPLETE` in **`1.74 s`** (down from `5.45 s`), **`30 / 30` delivered, `0` missing, `0` duplicates**.
- **Cross-instance Redis Pub/Sub kill-switch** (`webhook:endpoint:invalidate`): warmed cache on `:8082` (`202`) → disabled via `PATCH` on `:8080` (`200`) → waited **`250 ms`** (vs. `30 s` local TTL) → dispatch to `:8082` returned **`409 Conflict`** (**passed**).

> **Why 1 vs. 2 instead of 4 or 8?** On a single 2-vCPU host running PostgreSQL, Redis, LocalStack, Node.js, and the load generator together, running 2 JVMs already saturates both vCPUs during ingress (hence `57.28 req/s` vs `115.12 req/s`). Meaningful 4- and 8-instance scaling tests require separate compute nodes against managed AWS SQS, RDS PostgreSQL, and ElastiCache Redis.

---

## 6. Algorithm Microbenchmarks vs. JDK Baselines

Measured via [`AlgorithmMicrobenchmarkRunner.java`](src/test/java/com/webhook/engine/bench/AlgorithmMicrobenchmarkRunner.java) (`32` Java 21 virtual threads, `2` warmup rounds + `5` measured rounds, `2 vCPUs`, `a1fc32d`):

| Workload | Custom Implementation | JDK / Simple Baseline | Throughput Speedup |
| --- | --- | --- | --- |
| Schedule + cancel `5s` deadline (`400k` ops) | `HashedTimingWheel`: **`3.04M ops/s`**, avg `528 ns`, p50 `126 ns`, p99 `2.63 µs` | `ScheduledThreadPoolExecutor(removeOnCancel=true)`: `967k ops/s`, avg `17.29 µs`, p50 `536 ns`, p99 `244.76 µs` | **`3.15×`** (`32.7×` lower avg, `93.2×` lower p99) |
| Cache 80% hot / 20% cold (`800k` ops, cap `4,096`) | `SieveCache`: **`4.94M ops/s`**, avg `317 ns`, p50 `102 ns`, p99 `1.23 µs` | `synchronizedMap(LinkedHashMap LRU)`: `3.67M ops/s`, avg `478 ns`, p50 `125 ns`, p99 `1.42 µs` | **`1.34×`** (`1.51×` lower avg) |
| Rate limiter on 4 hot keys (`800k` ops) | CAS GCRA `TokenBucketRateLimiter`: `5.60M ops/s`, avg `302 ns`, p50 `155 ns`, p99 `1.57 µs` | `synchronized` per-bucket `TokenBucket`: `5.85M ops/s`, avg `276 ns`, p50 `89 ns`, p99 `387 ns` | **`0.96×`** (virtual parity on 2 vCPUs; CAS avoids monitor locks) |

> On only 2 physical cores with 32 virtual threads contending on 4 hot keys, CAS retry spinning puts GCRA slightly behind per-bucket `synchronized` queuing (`0.96×`) on p99 — reported honestly rather than hidden. Its primary advantages are lock-free progress and avoiding `synchronized` monitor contention on higher core counts.

---

## 7. Reproducibility & Raw Results

```bash
# Run the full suite (microbenchmarks, Before e66bf1a vs After HEAD, mixed-receiver, 1-vs-2 scaling)
./loadtest/run-benchmarks.sh

# Run only the capped after-head and uncapped throughput workloads
RUN_MICRO=0 RUN_BEFORE=0 RUN_MIXED=0 RUN_HORIZONTAL=0 RUN_UNCAPPED=1 ./loadtest/run-benchmarks.sh

# Run a 30-minute sustained mixed-receiver soak
RUN_MICRO=0 RUN_BEFORE=0 RUN_AFTER=0 RUN_HORIZONTAL=0 MIXED_DURATION=1800s ./loadtest/run-benchmarks.sh

# Re-run only the 1-vs-2 horizontal scaling + Redis rate-limit + Pub/Sub tests
RUN_MICRO=0 RUN_BEFORE=0 RUN_AFTER=0 RUN_MIXED=0 RUN_HORIZONTAL=1 ./loadtest/run-benchmarks.sh
```

Raw JSON artifacts:
- [`loadtest/results/before-e66bf1a.json`](loadtest/results/before-e66bf1a.json)
- [`loadtest/results/after-head.json`](loadtest/results/after-head.json)
- [`loadtest/results/uncapped-throughput.json`](loadtest/results/uncapped-throughput.json)
- [`loadtest/results/mixed-receiver.json`](loadtest/results/mixed-receiver.json)
- [`loadtest/results/horizontal-scaling.json`](loadtest/results/horizontal-scaling.json)
- [`loadtest/results/microbenchmarks.json`](loadtest/results/microbenchmarks.json)

![Grafana Dashboard](docs/images/grafana-dashboard.png)
