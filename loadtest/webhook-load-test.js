import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const acceptedEvents = new Counter('webhook_events_accepted');
const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const TARGET_URL = __ENV.TARGET_URL || 'https://httpbin.org/post';

export const options = {
  scenarios: {
    steady_tenant: {
      executor: 'constant-arrival-rate',
      rate: 25,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 10,
      maxVUs: 50,
      exec: 'dispatchSteady',
    },
    noisy_neighbor_burst: {
      executor: 'ramping-arrival-rate',
      startRate: 10,
      timeUnit: '1s',
      preAllocatedVUs: 20,
      maxVUs: 100,
      stages: [
        { target: 150, duration: '10s' },
        { target: 150, duration: '10s' },
        { target: 10, duration: '10s' },
      ],
      exec: 'dispatchBurst',
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<200', 'p(99)<500'],
    'http_req_failed{tenant:steady}': ['rate==0'],
  },
};

const STEADY_API_KEY = __ENV.STEADY_API_KEY || __ENV.API_KEY || 'dev-api-key';
const BURST_API_KEY = __ENV.BURST_API_KEY || 'tenant-b-key';

export function setup() {
  const steadyRes = http.post(
    `${BASE_URL}/api/v1/endpoints`,
    JSON.stringify({
      targetUrl: TARGET_URL,
      signingSecret: 'whsec_steady_loadtest',
      maxRequestsPerSecond: 50,
      burstCapacity: 100,
    }),
    { headers: { 'Content-Type': 'application/json', 'X-Api-Key': STEADY_API_KEY } }
  );
  if (steadyRes.status !== 201) {
    throw new Error(`Failed to register steady endpoint: ${steadyRes.status} ${steadyRes.body}`);
  }

  const burstRes = http.post(
    `${BASE_URL}/api/v1/endpoints`,
    JSON.stringify({
      targetUrl: TARGET_URL,
      signingSecret: 'whsec_noisy_loadtest',
      maxRequestsPerSecond: 20,
      burstCapacity: 40,
    }),
    { headers: { 'Content-Type': 'application/json', 'X-Api-Key': BURST_API_KEY } }
  );
  if (burstRes.status !== 201) {
    throw new Error(`Failed to register burst endpoint: ${burstRes.status} ${burstRes.body}`);
  }

  return {
    steadyEndpointId: steadyRes.json('id'),
    burstEndpointId: burstRes.json('id'),
  };
}

function sendEvent(endpointId, apiKey, tenantTag, eventType) {
  const idemKey = `${endpointId}-${__VU}-${__ITER}-${Date.now()}`;
  const res = http.post(
    `${BASE_URL}/api/v1/webhooks/dispatch`,
    JSON.stringify({
      endpointId,
      eventType,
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

export function dispatchSteady(data) {
  sendEvent(data.steadyEndpointId, STEADY_API_KEY, 'steady', 'invoice.paid');
}

export function dispatchBurst(data) {
  sendEvent(data.burstEndpointId, BURST_API_KEY, 'noisy', 'event.burst');
}
