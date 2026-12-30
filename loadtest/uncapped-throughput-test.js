import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const acceptedEvents = new Counter('webhook_events_accepted');
const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const RECEIVER_BASE = __ENV.RECEIVER_BASE || 'http://127.0.0.1:9999';
const DURATION = __ENV.DURATION || '30s';
const TENANT_A_API_KEY = __ENV.TENANT_A_API_KEY || 'dev-api-key';
const TENANT_B_API_KEY = __ENV.TENANT_B_API_KEY || 'tenant-b-key';

export const options = {
  scenarios: {
    tenant_a: {
      executor: 'constant-arrival-rate',
      rate: 60,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 20,
      maxVUs: 80,
      exec: 'dispatchTenantA',
    },
    tenant_b: {
      executor: 'constant-arrival-rate',
      rate: 60,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 20,
      maxVUs: 80,
      exec: 'dispatchTenantB',
    },
  },
  thresholds: {
    http_req_failed: ['rate==0'],
    http_req_duration: ['p(95)<200'],
  },
};

function registerEndpoint(apiKey, label) {
  const res = http.post(
    `${BASE_URL}/api/v1/endpoints`,
    JSON.stringify({
      targetUrl: `${RECEIVER_BASE}/fast?delayMs=20`,
      signingSecret: `whsec_uncapped_${label}`,
      maxRequestsPerSecond: 500,
      burstCapacity: 1000,
    }),
    { headers: { 'Content-Type': 'application/json', 'X-Api-Key': apiKey } }
  );
  if (res.status !== 201) {
    throw new Error(`Failed to register ${label} endpoint: ${res.status} ${res.body}`);
  }
  return res.json('id');
}

export function setup() {
  return {
    tenantAEndpointId: registerEndpoint(TENANT_A_API_KEY, 'tenant_a'),
    tenantBEndpointId: registerEndpoint(TENANT_B_API_KEY, 'tenant_b'),
  };
}

function sendEvent(endpointId, apiKey, tenantTag) {
  const idemKey = `${tenantTag}-${__VU}-${__ITER}-${Date.now()}`;
  const res = http.post(
    `${BASE_URL}/api/v1/webhooks/dispatch`,
    JSON.stringify({
      endpointId,
      eventType: 'bench.uncapped',
      payload: JSON.stringify({ ts: Date.now(), tenant: tenantTag, vu: __VU, iter: __ITER }),
    }),
    {
      headers: {
        'Content-Type': 'application/json',
        'X-Api-Key': apiKey,
        'Idempotency-Key': idemKey,
      },
      tags: { tenant: tenantTag },
    }
  );
  const ok = check(res, {
    'status is 202': (r) => r.status === 202,
  });
  if (ok) {
    acceptedEvents.add(1);
  }
}

export function dispatchTenantA(data) {
  sendEvent(data.tenantAEndpointId, TENANT_A_API_KEY, 'tenant_a');
}

export function dispatchTenantB(data) {
  sendEvent(data.tenantBEndpointId, TENANT_B_API_KEY, 'tenant_b');
}
