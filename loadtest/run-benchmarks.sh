#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RESULTS_DIR="${ROOT_DIR}/loadtest/results"
BEFORE_SHA="${BEFORE_SHA:-e66bf1a}"
MIXED_DURATION="${MIXED_DURATION:-180s}"
SCALE_COUNT="${SCALE_COUNT:-1500}"
SKIP_BEFORE="${SKIP_BEFORE:-0}"
RUN_MICRO="${RUN_MICRO:-1}"
RUN_BEFORE="${RUN_BEFORE:-1}"
if [[ "${SKIP_BEFORE}" == "1" ]]; then
  RUN_BEFORE="0"
fi
RUN_AFTER="${RUN_AFTER:-1}"
RUN_MIXED="${RUN_MIXED:-1}"
RUN_HORIZONTAL="${RUN_HORIZONTAL:-1}"
HEAD_SHA="$(git -C "${ROOT_DIR}" rev-parse --short HEAD)"

mkdir -p "${RESULTS_DIR}"

TMP_DIR="$(mktemp -d /tmp/webhook-bench-XXXXXX)"
APP_PID_1=""
APP_PID_2=""
RECEIVER_PID=""
BEFORE_WT=""

stop_pid() {
  local pid="${1:-}"
  if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
    kill "${pid}" 2>/dev/null || true
    for _ in $(seq 1 20); do
      kill -0 "${pid}" 2>/dev/null || break
      sleep 0.5
    done
    kill -9 "${pid}" 2>/dev/null || true
    wait "${pid}" 2>/dev/null || true
  fi
}

cleanup() {
  local rc=$?
  if (( rc != 0 )) && [[ -d "${TMP_DIR}" ]]; then
    echo "[bench] ERROR (exit ${rc}). Dumping recent logs:" >&2
    for f in "${TMP_DIR}"/*.log; do
      if [[ -f "${f}" ]]; then
        echo "=== ${f} ===" >&2
        tail -n 60 "${f}" >&2 || true
      fi
    done
  fi
  echo "[bench] Cleaning up background processes, worktree, and Docker stack..."
  stop_pid "${APP_PID_1}"
  stop_pid "${APP_PID_2}"
  stop_pid "${RECEIVER_PID}"
  if [[ -n "${BEFORE_WT}" ]] && [[ -d "${BEFORE_WT}" ]]; then
    git -C "${ROOT_DIR}" worktree remove --force "${BEFORE_WT}" 2>/dev/null || rm -rf "${BEFORE_WT}"
  fi
  rm -rf "${TMP_DIR}"
  docker compose -f "${ROOT_DIR}/docker-compose.yml" down -v >/dev/null 2>&1 || true
}
trap cleanup EXIT

reset_infra() {
  echo "[bench] Resetting PostgreSQL, Redis, and LocalStack SQS..."
  stop_pid "${APP_PID_1}"; APP_PID_1=""
  stop_pid "${APP_PID_2}"; APP_PID_2=""
  docker compose -f "${ROOT_DIR}/docker-compose.yml" down -v >/dev/null 2>&1 || true
  docker compose -f "${ROOT_DIR}/docker-compose.yml" up -d postgres redis localstack

  echo "[bench] Waiting for Postgres, Redis, and LocalStack SQS queue..."
  for i in $(seq 1 60); do
    if timeout 10 docker exec webhook-postgres pg_isready -U webhook -d webhook_engine >/dev/null 2>&1 \
      && timeout 10 docker exec webhook-redis redis-cli ping >/dev/null 2>&1 \
      && curl -sf --max-time 5 http://127.0.0.1:4566/_localstack/health >/dev/null 2>&1 \
      && timeout 10 docker exec webhook-localstack awslocal sqs get-queue-url --queue-name webhooks-queue >/dev/null 2>&1 \
      && timeout 10 docker exec webhook-localstack awslocal sqs get-queue-url --queue-name webhooks-dlq >/dev/null 2>&1; then
      echo "[bench] Infrastructure ready (${i}s)"
      return 0
    fi
    if (( i % 10 == 0 )); then
      echo "[bench] Still waiting for infra (${i}s)..."
    fi
    sleep 1
  done
  echo "[bench] ERROR: Infrastructure failed to become ready" >&2
  exit 1
}

start_receiver() {
  if [[ -n "${RECEIVER_PID}" ]] && kill -0 "${RECEIVER_PID}" 2>/dev/null; then
    curl -sf -X POST http://127.0.0.1:9999/reset >/dev/null
    return 0
  fi
  node "${ROOT_DIR}/loadtest/mock-receiver.mjs" >"${TMP_DIR}/receiver.log" 2>&1 &
  RECEIVER_PID=$!
  for _ in $(seq 1 30); do
    if curl -sf --max-time 2 http://127.0.0.1:9999/stats >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.25
  done
  echo "[bench] ERROR: mock-receiver failed to start" >&2
  exit 1
}

wait_app_health() {
  local port="$1"
  local pid="$2"
  for i in $(seq 1 120); do
    if ! kill -0 "${pid}" 2>/dev/null; then
      echo "[bench] ERROR: App PID ${pid} exited prematurely before becoming healthy on :${port}" >&2
      return 1
    fi
    if curl -sf --max-time 2 "http://127.0.0.1:${port}/actuator/health" | grep -q '"UP"'; then
      echo "[bench] App PID ${pid} healthy on :${port}" >&2
      return 0
    fi
    sleep 0.5
  done
  echo "[bench] ERROR: App on management port ${port} failed health check" >&2
  return 1
}

start_app() {
  local jar="$1"
  local http_port="$2"
  local mgmt_port="$3"
  local log_file="$4"
  shift 4
  java -Xmx768m -jar "${jar}" \
    --spring.profiles.active=docker \
    --server.port="${http_port}" \
    --management.server.port="${mgmt_port}" \
    "$@" \
    >"${log_file}" 2>&1 &
  local pid=$!
  wait_app_health "${mgmt_port}" "${pid}"
  echo "${pid}"
}

run_k6_and_drain() {
  local label="$1"
  local git_sha="$2"
  local jar="$3"
  local script="$4"
  local out_file="$5"
  shift 5

  reset_infra
  start_receiver
  APP_PID_1="$(start_app "${jar}" 8080 8081 "${TMP_DIR}/${label}.log")"

  local k6_summary="${TMP_DIR}/${label}-k6.json"
  local k6_exit=0
  echo "[bench] Running ${label} (${git_sha}) with ${script}..."
  set +e
  docker run --rm --network host \
    -u "$(id -u):$(id -g)" \
    -v "${ROOT_DIR}/loadtest:/scripts:ro" \
    -v "${TMP_DIR}:/out" \
    grafana/k6:latest run \
    --summary-export "/out/${label}-k6.json" \
    "$@" \
    "/scripts/${script}" | tee "${TMP_DIR}/${label}-k6.txt"
  k6_exit="${PIPESTATUS[0]}"
  set -e
  if (( k6_exit != 0 && k6_exit != 99 )); then
    echo "[bench] ERROR: k6 exited with unexpected status ${k6_exit}" >&2
    return "${k6_exit}"
  fi
  if (( k6_exit == 99 )); then
    echo "[bench] ${label}: k6 finished with exit 99 (threshold crossed); continuing to drain and collect metrics"
  fi

  local drain_start
  drain_start="$(date +%s%3N)"
  local outbox_drain_ms=""
  local last_unique=-1
  local stable_since=""
  local max_wait_ms=180000
  local expected
  expected="$(python3 - "${k6_summary}" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
m = d.get("metrics", {})
total = 0
for k in ("webhook_events_accepted", "webhook_events_accepted_healthy", "webhook_events_accepted_degraded"):
    if k in m:
        total += int(m[k].get("count", 0))
print(total)
PY
)"
  echo "[bench] ${label}: waiting for drain of ${expected} accepted events..."
  while true; do
    local now_ms
    now_ms="$(date +%s%3N)"
    local elapsed_ms=$((now_ms - drain_start))
    if (( elapsed_ms > max_wait_ms )); then
      echo "[bench] ${label}: reached max drain wait (${max_wait_ms}ms)"
      break
    fi

    local p1 p2 uniq
    p1="$(curl -sf http://127.0.0.1:8080/api/v1/outbox/stats -H "X-Api-Key: dev-api-key" | python3 -c 'import sys,json; print(json.load(sys.stdin)["pending"])')"
    p2="$(curl -sf http://127.0.0.1:8080/api/v1/outbox/stats -H "X-Api-Key: tenant-b-key" | python3 -c 'import sys,json; print(json.load(sys.stdin)["pending"])')"
    uniq="$(curl -sf http://127.0.0.1:9999/stats | python3 -c 'import sys,json; print(json.load(sys.stdin)["uniqueEventIds"])')"
    local total_pending=$((p1 + p2))

    if [[ -z "${outbox_drain_ms}" ]] && (( total_pending == 0 )); then
      outbox_drain_ms="${elapsed_ms}"
    fi
    if (( total_pending == 0 && uniq >= expected )); then
      break
    fi
    if (( uniq == last_unique )); then
      if [[ -z "${stable_since}" ]]; then
        stable_since="${now_ms}"
      elif (( total_pending == 0 && (now_ms - stable_since) >= 10000 )); then
        break
      fi
    else
      last_unique="${uniq}"
      stable_since=""
    fi
    sleep 0.5
  done

  local full_drain_ms=$(( $(date +%s%3N) - drain_start ))
  [[ -z "${outbox_drain_ms}" ]] && outbox_drain_ms="${full_drain_ms}"

  curl -sf http://127.0.0.1:9999/stats >"${TMP_DIR}/${label}-receiver.json"
  curl -sf http://127.0.0.1:8080/api/v1/outbox/stats -H "X-Api-Key: dev-api-key" >"${TMP_DIR}/${label}-outbox-default.json"
  curl -sf http://127.0.0.1:8080/api/v1/outbox/stats -H "X-Api-Key: tenant-b-key" >"${TMP_DIR}/${label}-outbox-b.json"
  curl -sf http://127.0.0.1:8081/actuator/prometheus >"${TMP_DIR}/${label}-prom.txt"

  python3 - "${git_sha}" "${label}" "${outbox_drain_ms}" "${full_drain_ms}" "${expected}" "${k6_exit}" \
    "${k6_summary}" "${TMP_DIR}/${label}-receiver.json" \
    "${TMP_DIR}/${label}-outbox-default.json" "${TMP_DIR}/${label}-outbox-b.json" \
    "${TMP_DIR}/${label}-prom.txt" "${out_file}" <<'PY'
import json, re, sys, datetime

git_sha, label, ob_ms, full_ms, expected, k6_exit = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5]), int(sys.argv[6])
k6 = json.load(open(sys.argv[7]))
recv = json.load(open(sys.argv[8]))
ob_def = json.load(open(sys.argv[9]))
ob_b = json.load(open(sys.argv[10]))
prom_text = open(sys.argv[11]).read()
out_path = sys.argv[12]

def pick(pattern):
    m = re.search(pattern, prom_text, re.M)
    return float(m.group(1)) if m else None

metrics = k6.get("metrics", {})
def mval(name, key):
    return metrics.get(name, {}).get(key)

heap_bytes = sum(
    float(m.group(1))
    for m in re.finditer(r'^jvm_memory_used_bytes\{[^}]*area="heap"[^}]*\}\s+([0-9.eE+-]+)$', prom_text, re.M)
)

result = {
    "label": label,
    "gitSha": git_sha,
    "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    "k6": {
        "exitCode": k6_exit,
        "httpReqsCount": mval("http_reqs", "count"),
        "httpReqsRate": mval("http_reqs", "rate"),
        "acceptedCount": expected,
        "httpReqFailedRate": mval("http_req_failed", "value"),
        "httpReqDuration": metrics.get("http_req_duration"),
        "healthyDuration": metrics.get("http_req_duration{tenant:healthy}"),
        "healthyFailed": metrics.get("http_req_failed{tenant:healthy}"),
        "steadyFailed": metrics.get("http_req_failed{tenant:steady}"),
        "checks": metrics.get("checks"),
    },
    "drain": {
        "outboxDrainSeconds": round(ob_ms / 1000.0, 2),
        "fullDeliveryDrainSeconds": round(full_ms / 1000.0, 2),
        "outboxTenantDefault": ob_def,
        "outboxTenantB": ob_b,
    },
    "receiver": recv,
    "prometheus": {
        "deliverySuccess": pick(r'^webhook_delivery_success_total\s+([0-9.eE+-]+)$'),
        "deliveryFailure": pick(r'^webhook_delivery_failure_total\s+([0-9.eE+-]+)$'),
        "deliveryDlq": pick(r'^webhook_delivery_dlq_total\s+([0-9.eE+-]+)$'),
        "deliveryRateLimited": pick(r'^webhook_delivery_rate_limited_total\s+([0-9.eE+-]+)$'),
        "deliveryCircuitOpen": pick(r'^webhook_delivery_circuit_open_total\s+([0-9.eE+-]+)$'),
        "outboxPending": pick(r'^webhook_outbox_pending\s+([0-9.eE+-]+)$'),
        "outboxFailed": pick(r'^webhook_outbox_failed\s+([0-9.eE+-]+)$'),
        "redisFallback": pick(r'^webhook_ratelimit_redis_fallback_total\s+([0-9.eE+-]+)$'),
        "e2eLatencyCount": pick(r'^webhook_delivery_e2e_latency_seconds_count\s+([0-9.eE+-]+)$'),
        "e2eLatencySumSec": pick(r'^webhook_delivery_e2e_latency_seconds_sum\s+([0-9.eE+-]+)$'),
        "e2eLatencyMaxSec": pick(r'^webhook_delivery_e2e_latency_seconds_max\s+([0-9.eE+-]+)$'),
        "jvmHeapUsedMiB": round(heap_bytes / (1024 * 1024), 2) if heap_bytes > 0 else None,
    },
}
with open(out_path, "w") as f:
    json.dump(result, f, indent=2)
    f.write("\n")
print(f"[bench] Saved {out_path}")
PY
  stop_pid "${APP_PID_1}"; APP_PID_1=""
}

echo "[bench] Host: $(nproc) vCPU, $(free -h | awk '/Mem:/ {print $2}') RAM, HEAD=${HEAD_SHA}"

# Step A: Algorithm microbenchmarks vs JDK baselines
if [[ "${RUN_MICRO}" == "1" ]]; then
  echo "[bench] Step A: Compiling test classes and running AlgorithmMicrobenchmarkRunner..."
  mvn -f "${ROOT_DIR}/pom.xml" -B -q test-compile dependency:build-classpath -Dmdep.outputFile="${TMP_DIR}/cp.txt"
  CP="${ROOT_DIR}/target/classes:${ROOT_DIR}/target/test-classes:$(cat "${TMP_DIR}/cp.txt")"
  java -cp "${CP}" com.webhook.engine.bench.AlgorithmMicrobenchmarkRunner \
    "${RESULTS_DIR}/microbenchmarks.json" "${HEAD_SHA}"
fi

# Step B: Before (e66bf1a) benchmark
if [[ "${RUN_BEFORE}" == "1" ]] && git -C "${ROOT_DIR}" cat-file -e "${BEFORE_SHA}^{commit}" 2>/dev/null; then
  echo "[bench] Step B: Packaging baseline commit ${BEFORE_SHA}..."
  BEFORE_WT="${TMP_DIR}/before-wt"
  git -C "${ROOT_DIR}" worktree add --detach "${BEFORE_WT}" "${BEFORE_SHA}" >/dev/null
  mvn -f "${BEFORE_WT}/pom.xml" -B -q -DskipTests package
  BEFORE_JAR="$(ls "${BEFORE_WT}"/target/distributed-webhook-engine-*.jar | grep -v '\.original$' | head -n 1)"
  run_k6_and_drain "before-${BEFORE_SHA}" "${BEFORE_SHA}" "${BEFORE_JAR}" \
    "webhook-load-test.js" "${RESULTS_DIR}/before-${BEFORE_SHA}.json" \
    -e "BASE_URL=http://127.0.0.1:8080" \
    -e "TARGET_URL=http://127.0.0.1:9999/webhook"
  git -C "${ROOT_DIR}" worktree remove --force "${BEFORE_WT}" >/dev/null
  BEFORE_WT=""
fi

HEAD_JAR=""
if [[ "${RUN_AFTER}" == "1" || "${RUN_MIXED}" == "1" || "${RUN_HORIZONTAL}" == "1" ]]; then
  echo "[bench] Packaging HEAD (${HEAD_SHA})..."
  mvn -f "${ROOT_DIR}/pom.xml" -B -q -DskipTests package
  HEAD_JAR="$(ls "${ROOT_DIR}"/target/distributed-webhook-engine-*.jar | grep -v '\.original$' | head -n 1)"
fi

# Step C: After (HEAD) same load test
if [[ "${RUN_AFTER}" == "1" ]]; then
  run_k6_and_drain "after-head" "${HEAD_SHA}" "${HEAD_JAR}" \
    "webhook-load-test.js" "${RESULTS_DIR}/after-head.json" \
    -e "BASE_URL=http://127.0.0.1:8080" \
    -e "TARGET_URL=http://127.0.0.1:9999/webhook"
fi

# Step D: Sustained mixed-receiver resilience benchmark
if [[ "${RUN_MIXED}" == "1" ]]; then
  run_k6_and_drain "mixed-receiver" "${HEAD_SHA}" "${HEAD_JAR}" \
    "mixed-receiver-load-test.js" "${RESULTS_DIR}/mixed-receiver.json" \
    -e "BASE_URL=http://127.0.0.1:8080" \
    -e "RECEIVER_BASE=http://127.0.0.1:9999" \
    -e "DURATION=${MIXED_DURATION}"
fi

# Step E: Horizontal scaling (1 vs 2 instances) + Redis global rate limit + Pub/Sub kill-switch
if [[ "${RUN_HORIZONTAL}" == "1" ]]; then
  echo "[bench] Step E1: Horizontal scaling (1 instance)..."
  reset_infra
  start_receiver
  APP_PID_1="$(start_app "${HEAD_JAR}" 8080 8081 "${TMP_DIR}/scale-1.log" \
    --webhook.security.api-requests-per-second=500 \
    --webhook.security.api-burst-capacity=1000)"
  node "${ROOT_DIR}/loadtest/horizontal-scaling-test.mjs" \
    --mode=single \
    --urls=http://127.0.0.1:8080 \
    --mgmt=http://127.0.0.1:8081 \
    --receiver=http://127.0.0.1:9999 \
    --count="${SCALE_COUNT}" \
    --delayMs=30 \
    --out="${TMP_DIR}/scale-single.json"
  stop_pid "${APP_PID_1}"; APP_PID_1=""

  echo "[bench] Step E2: Horizontal scaling (2 instances)..."
  reset_infra
  start_receiver
  APP_PID_1="$(start_app "${HEAD_JAR}" 8080 8081 "${TMP_DIR}/scale-2a.log" \
    --webhook.security.api-requests-per-second=500 \
    --webhook.security.api-burst-capacity=1000)"
  APP_PID_2="$(start_app "${HEAD_JAR}" 8082 8083 "${TMP_DIR}/scale-2b.log" \
    --webhook.security.api-requests-per-second=500 \
    --webhook.security.api-burst-capacity=1000)"
  node "${ROOT_DIR}/loadtest/horizontal-scaling-test.mjs" \
    --mode=dual \
    --urls=http://127.0.0.1:8080,http://127.0.0.1:8082 \
    --mgmt=http://127.0.0.1:8081,http://127.0.0.1:8083 \
    --receiver=http://127.0.0.1:9999 \
    --count="${SCALE_COUNT}" \
    --delayMs=30 \
    --out="${TMP_DIR}/scale-dual.json"
  stop_pid "${APP_PID_1}"; APP_PID_1=""
  stop_pid "${APP_PID_2}"; APP_PID_2=""

  python3 - "${HEAD_SHA}" "${TMP_DIR}/scale-single.json" "${TMP_DIR}/scale-dual.json" "${RESULTS_DIR}/horizontal-scaling.json" <<'PY'
import json, sys, datetime
merged = {
    "gitSha": sys.argv[1],
    "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    "singleInstance": json.load(open(sys.argv[2])),
    "dualInstance": json.load(open(sys.argv[3])),
}
with open(sys.argv[4], "w") as f:
    json.dump(merged, f, indent=2)
    f.write("\n")
print(f"[bench] Saved {sys.argv[4]}")
PY
fi

echo "[bench] Selected benchmarks completed! Raw JSON saved in ${RESULTS_DIR}/"
