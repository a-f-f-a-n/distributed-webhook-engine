import fs from 'node:fs';
import path from 'node:path';

function parseArgs(argv) {
  const opts = {};
  for (const arg of argv) {
    if (arg.startsWith('--')) {
      const idx = arg.indexOf('=');
      if (idx > 0) {
        opts[arg.slice(2, idx)] = arg.slice(idx + 1);
      } else {
        opts[arg.slice(2)] = 'true';
      }
    }
  }
  return opts;
}

const args = parseArgs(process.argv.slice(2));
const mode = args.mode || 'single';
const urls = (args.urls || 'http://127.0.0.1:8080').split(',').map((s) => s.trim());
const mgmtUrls = (args.mgmt || 'http://127.0.0.1:8081').split(',').map((s) => s.trim());
const receiver = args.receiver || 'http://127.0.0.1:9999';
const count = Number(args.count || 1500);
const delayMs = Number(args.delayMs || 30);
const outPath = args.out || '';
const API_KEY = process.env.API_KEY || 'dev-api-key';

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function summarizeMs(samples) {
  if (samples.length === 0) return { count: 0, min: 0, avg: 0, p50: 0, p95: 0, p99: 0, max: 0 };
  const sorted = samples.slice().sort((a, b) => a - b);
  let sum = 0;
  for (let i = 0; i < sorted.length; i++) sum += sorted[i];
  const pct = (p) => sorted[Math.min(sorted.length - 1, Math.round((sorted.length - 1) * p))];
  return {
    count: sorted.length,
    min: Math.round(sorted[0] * 100) / 100,
    avg: Math.round((sum / sorted.length) * 100) / 100,
    p50: Math.round(pct(0.5) * 100) / 100,
    p95: Math.round(pct(0.95) * 100) / 100,
    p99: Math.round(pct(0.99) * 100) / 100,
    max: Math.round(sorted[sorted.length - 1] * 100) / 100,
  };
}

async function fetchJson(url, init = {}) {
  const res = await fetch(url, init);
  const text = await res.text();
  let json = null;
  try {
    json = JSON.parse(text);
  } catch {
    json = text;
  }
  return { status: res.status, json };
}

async function registerEndpoint(baseUrl, targetUrl, maxRequestsPerSecond, burstCapacity) {
  const { status, json } = await fetchJson(`${baseUrl}/api/v1/endpoints`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'X-Api-Key': API_KEY },
    body: JSON.stringify({
      targetUrl,
      signingSecret: 'whsec_scaling_bench',
      maxRequestsPerSecond,
      burstCapacity,
    }),
  });
  if (status !== 201) {
    throw new Error(`Failed to register endpoint on ${baseUrl}: ${status} ${JSON.stringify(json)}`);
  }
  return json.id;
}

async function waitForDrain(expectedUnique, outboxUrl, timeoutMs = 180_000) {
  const startMs = Date.now();
  let outboxDrainedMs = null;
  let lastUnique = -1;
  let stableSinceMs = null;

  while (Date.now() - startMs < timeoutMs) {
    const [outboxRes, statsRes] = await Promise.all([
      fetchJson(outboxUrl, { headers: { 'X-Api-Key': API_KEY } }),
      fetchJson(`${receiver}/stats`),
    ]);
    const pending = outboxRes.json?.pending ?? -1;
    const unique = statsRes.json?.uniqueEventIds ?? 0;

    if (outboxDrainedMs === null && pending === 0) {
      outboxDrainedMs = Date.now() - startMs;
    }
    if (pending === 0 && unique >= expectedUnique) {
      return {
        outboxDrainSeconds: Math.round((outboxDrainedMs ?? (Date.now() - startMs)) / 10) / 100,
        fullDeliveryDrainSeconds: Math.round((Date.now() - startMs) / 10) / 100,
        stats: statsRes.json,
        outbox: outboxRes.json,
      };
    }
    if (unique === lastUnique) {
      if (stableSinceMs === null) stableSinceMs = Date.now();
      if (pending === 0 && Date.now() - stableSinceMs > 10_000) {
        return {
          outboxDrainSeconds: Math.round((outboxDrainedMs ?? (Date.now() - startMs)) / 10) / 100,
          fullDeliveryDrainSeconds: Math.round((Date.now() - startMs) / 10) / 100,
          stats: statsRes.json,
          outbox: outboxRes.json,
          timedOutWaitingForFullDelivery: true,
        };
      }
    } else {
      lastUnique = unique;
      stableSinceMs = null;
    }
    await sleep(250);
  }
  const statsRes = await fetchJson(`${receiver}/stats`);
  const outboxRes = await fetchJson(outboxUrl, { headers: { 'X-Api-Key': API_KEY } });
  return {
    outboxDrainSeconds: outboxDrainedMs !== null ? Math.round(outboxDrainedMs / 10) / 100 : null,
    fullDeliveryDrainSeconds: Math.round((Date.now() - startMs) / 10) / 100,
    stats: statsRes.json,
    outbox: outboxRes.json,
    timedOutWaitingForFullDelivery: true,
  };
}

async function runThroughputTest() {
  await fetchJson(`${receiver}/reset`, { method: 'POST' });
  const endpointId = await registerEndpoint(urls[0], `${receiver}/fast?delayMs=${delayMs}`, 500, 1000);
  // Warm instance 2 endpoint cache if dual
  await sleep(100);

  const acceptedIds = [];
  const ingressLatencies = [];
  let non202 = 0;
  let nextSeq = 0;
  const concurrency = 25;

  const t0 = Date.now();
  const worker = async () => {
    while (true) {
      const seq = nextSeq++;
      if (seq >= count) return;
      const targetBase = urls[seq % urls.length];
      const reqStart = performance.now();
      const { status, json } = await fetchJson(`${targetBase}/api/v1/webhooks/dispatch`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Api-Key': API_KEY,
          'Idempotency-Key': `scale-${mode}-${seq}-${t0}`,
        },
        body: JSON.stringify({
          endpointId,
          eventType: 'bench.scale',
          payload: JSON.stringify({ ts: Date.now(), seq }),
        }),
      });
      ingressLatencies.push(performance.now() - reqStart);
      if (status === 202 && json?.eventId) {
        acceptedIds.push(json.eventId);
      } else {
        non202++;
      }
    }
  };
  await Promise.all(Array.from({ length: concurrency }, () => worker()));
  const ingestElapsedSec = (Date.now() - t0) / 1000;

  const drain = await waitForDrain(acceptedIds.length, `${urls[0]}/api/v1/outbox/stats`, 180_000);
  const totalElapsedSec = ingestElapsedSec + drain.fullDeliveryDrainSeconds;
  const reconcile = await fetchJson(`${receiver}/reconcile`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ acceptedEventIds: acceptedIds }),
  });

  const mgmtMetrics = {};
  for (let i = 0; i < mgmtUrls.length; i++) {
    const res = await fetch(`${mgmtUrls[i]}/actuator/prometheus`);
    const text = res.ok ? await res.text() : '';
    const pick = (metric) => {
      const m = text.match(new RegExp(`^${metric}(?:\\{[^}]*\\})?\\s+([0-9.eE+-]+)$`, 'm'));
      return m ? Number(m[1]) : null;
    };
    mgmtMetrics[`instance_${i + 1}`] = {
      deliverySuccess: pick('webhook_delivery_success_total'),
      deliveryFailure: pick('webhook_delivery_failure_total'),
      rateLimited: pick('webhook_delivery_rate_limited_total'),
      circuitOpen: pick('webhook_delivery_circuit_open_total'),
      dlq: pick('webhook_delivery_dlq_total'),
      outboxPending: pick('webhook_outbox_pending'),
      outboxFailed: pick('webhook_outbox_failed'),
      redisFallback: pick('webhook_ratelimit_redis_fallback_total'),
    };
  }

  return {
    instances: urls.length,
    targetCount: count,
    receiverDelayMs: delayMs,
    accepted: acceptedIds.length,
    non202,
    ingestSeconds: Math.round(ingestElapsedSec * 100) / 100,
    ingestRps: Math.round((acceptedIds.length / ingestElapsedSec) * 100) / 100,
    ingressLatencyMs: summarizeMs(ingressLatencies),
    outboxDrainAfterIngestSeconds: drain.outboxDrainSeconds,
    fullDeliveryDrainAfterIngestSeconds: drain.fullDeliveryDrainSeconds,
    totalWallSeconds: Math.round(totalElapsedSec * 100) / 100,
    effectiveDeliveryRps: Math.round(((reconcile.json?.delivered ?? 0) / totalElapsedSec) * 100) / 100,
    reconciliation: reconcile.json,
    e2eLatencyMs: drain.stats?.overallE2eLatencyMs,
    metrics: mgmtMetrics,
  };
}

async function runGlobalRateLimitTest() {
  await fetchJson(`${receiver}/reset`, { method: 'POST' });
  const endpointId = await registerEndpoint(urls[0], `${receiver}/fast?delayMs=0`, 10, 10);
  const t0 = Date.now();
  const acceptedIds = [];
  await Promise.all(
    Array.from({ length: 30 }, (_, seq) =>
      fetchJson(`${urls[seq % urls.length]}/api/v1/webhooks/dispatch`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Api-Key': API_KEY,
          'Idempotency-Key': `rl-${seq}-${t0}`,
        },
        body: JSON.stringify({
          endpointId,
          eventType: 'bench.ratelimit',
          payload: JSON.stringify({ ts: Date.now(), seq }),
        }),
      }).then(({ status, json }) => {
        if (status === 202 && json?.eventId) acceptedIds.push(json.eventId);
      })
    )
  );

  // Wait for first arrival on receiver, then snapshot at +1.1s
  let firstArrivalMs = null;
  const pollStart = Date.now();
  while (Date.now() - pollStart < 15_000) {
    const s = await fetchJson(`${receiver}/stats`);
    if ((s.json?.uniqueEventIds ?? 0) >= 1) {
      firstArrivalMs = Date.now();
      break;
    }
    await sleep(50);
  }
  if (firstArrivalMs !== null) {
    const remaining = Math.max(0, 1100 - (Date.now() - firstArrivalMs));
    await sleep(remaining);
  }
  const snap = await fetchJson(`${receiver}/stats`);
  const deliveredIn1_1s = snap.json?.uniqueEventIds ?? 0;

  const drain = await waitForDrain(acceptedIds.length, `${urls[0]}/api/v1/outbox/stats`, 60_000);
  const reconcile = await fetchJson(`${receiver}/reconcile`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ acceptedEventIds: acceptedIds }),
  });

  return {
    configuredLimitRps: 10,
    configuredBurst: 10,
    dispatchedAcrossBothInstances: acceptedIds.length,
    deliveredWithin1_1s: deliveredIn1_1s,
    reconciliation: reconcile.json,
    fullDrainSeconds: drain.fullDeliveryDrainSeconds,
  };
}

async function runPubSubKillSwitchTest() {
  await fetchJson(`${receiver}/reset`, { method: 'POST' });
  const endpointId = await registerEndpoint(urls[0], `${receiver}/fast?delayMs=0`, 50, 100);
  const now = Date.now();

  // Warm instance 2 cache
  const warm = await fetchJson(`${urls[1]}/api/v1/webhooks/dispatch`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Api-Key': API_KEY,
      'Idempotency-Key': `ps-warm-${now}`,
    },
    body: JSON.stringify({
      endpointId,
      eventType: 'bench.pubsub',
      payload: JSON.stringify({ ts: now, step: 'warm' }),
    }),
  });

  // Disable on instance 1
  const patch = await fetchJson(`${urls[0]}/api/v1/endpoints/${endpointId}?enabled=false`, {
    method: 'PATCH',
    headers: { 'X-Api-Key': API_KEY },
  });

  await sleep(250);

  // Dispatch immediately on instance 2 (well inside 30s local TTL)
  const afterDisable = await fetchJson(`${urls[1]}/api/v1/webhooks/dispatch`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Api-Key': API_KEY,
      'Idempotency-Key': `ps-after-${now}`,
    },
    body: JSON.stringify({
      endpointId,
      eventType: 'bench.pubsub',
      payload: JSON.stringify({ ts: Date.now(), step: 'after' }),
    }),
  });

  return {
    endpointId,
    warmDispatchOnInstance2Status: warm.status,
    disableOnInstance1Status: patch.status,
    dispatchOnInstance2After250msStatus: afterDisable.status,
    passed: warm.status === 202 && patch.status === 200 && afterDisable.status === 409,
  };
}

const result = {
  mode,
  timestamp: new Date().toISOString(),
  throughput: await runThroughputTest(),
};

if (mode === 'dual' && urls.length >= 2) {
  result.globalRedisRateLimit = await runGlobalRateLimitTest();
  result.pubSubKillSwitch = await runPubSubKillSwitchTest();
}

const formatted = JSON.stringify(result, null, 2);
if (outPath) {
  fs.mkdirSync(path.dirname(outPath), { recursive: true });
  fs.writeFileSync(outPath, formatted + '\n');
  console.log(`Wrote horizontal scaling result to ${outPath}`);
}
console.log(formatted);
