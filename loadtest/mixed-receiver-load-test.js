import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const acceptedHealthy = new Counter('webhook_events_accepted_healthy');
const acceptedDegraded = new Counter('webhook_events_accepted_degraded');

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const RECEIVER_BASE = __ENV.RECEIVER_BASE || 'http://127.0.0.1:9999';
const DURATION = __ENV.DURATION || '180s';
const HEALTHY_API_KEY = __ENV.HEALTHY_API_KEY || 'dev-api-key';
const DEGRADED_API_KEY = __ENV.DEGRADED_API_KEY || 'tenant-b-key';

export const options = {
  scenarios: {
    healthy_tenant: {
      executor: 'constant-arrival-rate',
      rate: 20,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 10,
      maxVUs: 40,
      exec: 'dispatchHealthy',
    },
    degraded_tenant: {
      executor: 'constant-arrival-rate',
      rate: 20,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 10,
      maxVUs: 40,
      exec: 'dispatchDegraded',
    },
  },
  thresholds: {
    'http_req_failed{tenant:healthy}': ['rate==0'],
    'http_req_duration{tenant:healthy}': ['p(95)<200'],
  },
};

function registerEndpoint(apiKey, targetUrl, secret, maxRps, burst) {
  const res = http.post(
    `${BASE_URL}/api/v1/endpoints`,
    JSON.stringify({
      targetUrl,
      signingSecret: secret,
      maxRequestsPerSecond: maxRps,
      burstCapacity: burst,
    }),
    { headers: { 'Content-Type': 'application/json', 'X-Api-Key': apiKey } }
  );
  if (res.status !== 201) {
    throw new Error(`Failed to register ${targetUrl}: ${res.status} ${res.body}`);
  }
  return res.json('id');
}

export function setup() {
  return {
    healthyId: registerEndpoint(
      HEALTHY_API_KEY,
      `${RECEIVER_BASE}/fast?delayMs=40`,
      'whsec_healthy_bench',
      60,
      120
    ),
    slowId: registerEndpoint(
      DEGRADED_API_KEY,
      `${RECEIVER_BASE}/slow?delayMs=800`,
      'whsec_slow_bench',
      30,
      60
    ),
    flakyId: registerEndpoint(
      DEGRADED_API_KEY,
      `${RECEIVER_BASE}/flaky?delayMs=50&fail503Rate=0.20&rate429Rate=0.10`,
      'whsec_flaky_bench',
      30,
      60
    ),
    trickleId: registerEndpoint(
      DEGRADED_API_KEY,
      `${RECEIVER_BASE}/trickle?chunks=10&intervalMs=200`,
      'whsec_trickle_bench',
      30,
      60
    ),
  };
}

function sendEvent(endpointId, apiKey, tenantTag, kind) {
  const idemKey = `${kind}-${__VU}-${__ITER}-${Date.now()}`;
  const res = http.post(
    `${BASE_URL}/api/v1/webhooks/dispatch`,
    JSON.stringify({
      endpointId,
      eventType: `bench.${kind}`,
      payload: JSON.stringify({ ts: Date.now(), tenant: tenantTag, kind, vu: __VU, iter: __ITER }),
    }),
    {
      headers: {
        'Content-Type': 'application/json',
        'X-Api-Key': apiKey,
        'Idempotency-Key': idemKey,
      },
      tags: { tenant: tenantTag, kind },
    }
  );
  const ok = check(res, {
    'status is 202': (r) => r.status === 202,
  });
  if (ok) {
    if (tenantTag === 'healthy') acceptedHealthy.add(1);
    else acceptedDegraded.add(1);
  }
}

export function dispatchHealthy(data) {
  sendEvent(data.healthyId, HEALTHY_API_KEY, 'healthy', 'fast');
}

export function dispatchDegraded(data) {
  const bucket = __ITER % 20;
  if (bucket < 9) {
    sendEvent(data.slowId, DEGRADED_API_KEY, 'degraded', 'slow');
  } else if (bucket < 18) {
    sendEvent(data.flakyId, DEGRADED_API_KEY, 'degraded', 'flaky');
  } else {
    sendEvent(data.trickleId, DEGRADED_API_KEY, 'degraded', 'trickle');
  }
}
