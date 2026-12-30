import http from 'node:http';

const PORT = Number(process.env.PORT || 9999);
const HOST = process.env.HOST || '127.0.0.1';
const MAX_LATENCY_SAMPLES = 500_000;

function createRouteStats() {
  return {
    received: 0,
    uniqueDelivered: 0,
    duplicates: 0,
    statusCounts: { 200: 0, 429: 0, 503: 0 },
    latencies: [],
  };
}

let totalReceived = 0;
let duplicateDeliveries = 0;
let overallStatusCounts = { 200: 0, 429: 0, 503: 0 };
let deliveredEventIds = new Set();
let overallLatencies = [];
let routes = new Map();
let tenants = new Map();

function resetState() {
  totalReceived = 0;
  duplicateDeliveries = 0;
  overallStatusCounts = { 200: 0, 429: 0, 503: 0 };
  deliveredEventIds = new Set();
  overallLatencies = [];
  routes = new Map();
  tenants = new Map();
}

function getBucketStats(map, key) {
  let stats = map.get(key);
  if (!stats) {
    stats = createRouteStats();
    map.set(key, stats);
  }
  return stats;
}

function recordBucket(stats, eventId, statusCode, latencyMs, countDuplicate) {
  stats.received++;
  stats.statusCounts[statusCode] = (stats.statusCounts[statusCode] || 0) + 1;
  if (statusCode === 200) {
    if (eventId) {
      if (countDuplicate) {
        stats.duplicates++;
      } else {
        stats.uniqueDelivered++;
      }
    } else {
      stats.uniqueDelivered++;
    }
    if (Number.isFinite(latencyMs) && latencyMs >= 0 && stats.latencies.length < MAX_LATENCY_SAMPLES) {
      stats.latencies.push(latencyMs);
    }
  }
}

function recordOutcome(pathname, eventId, statusCode, latencyMs, tenant) {
  totalReceived++;
  overallStatusCounts[statusCode] = (overallStatusCounts[statusCode] || 0) + 1;
  let isDuplicate = false;
  if (statusCode === 200) {
    if (eventId) {
      if (deliveredEventIds.has(eventId)) {
        duplicateDeliveries++;
        isDuplicate = true;
      } else {
        deliveredEventIds.add(eventId);
      }
    }
    if (Number.isFinite(latencyMs) && latencyMs >= 0 && overallLatencies.length < MAX_LATENCY_SAMPLES) {
      overallLatencies.push(latencyMs);
    }
  }
  recordBucket(getBucketStats(routes, pathname), eventId, statusCode, latencyMs, isDuplicate);
  if (tenant) {
    recordBucket(getBucketStats(tenants, tenant), eventId, statusCode, latencyMs, isDuplicate);
  }
}

function summarizeLatencies(samples) {
  if (samples.length === 0) {
    return { count: 0, min: 0, avg: 0, p50: 0, p95: 0, p99: 0, max: 0 };
  }
  const sorted = samples.slice().sort((a, b) => a - b);
  let sum = 0;
  for (let i = 0; i < sorted.length; i++) {
    sum += sorted[i];
  }
  const pct = (p) => sorted[Math.min(sorted.length - 1, Math.round((sorted.length - 1) * p))];
  return {
    count: sorted.length,
    min: sorted[0],
    avg: Math.round((sum / sorted.length) * 100) / 100,
    p50: pct(0.5),
    p95: pct(0.95),
    p99: pct(0.99),
    max: sorted[sorted.length - 1],
  };
}

function readBody(req) {
  return new Promise((resolve) => {
    const chunks = [];
    req.on('data', (chunk) => chunks.push(chunk));
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', () => resolve(''));
  });
}

function extractPayloadMeta(rawBody) {
  if (!rawBody) return { ts: null, tenant: null };
  try {
    const parsed = JSON.parse(rawBody);
    return {
      ts: typeof parsed.ts === 'number' ? parsed.ts : null,
      tenant: typeof parsed.tenant === 'string' && parsed.tenant.length > 0 ? parsed.tenant : null,
    };
  } catch {
    return { ts: null, tenant: null };
  }
}

function sendJson(res, status, obj) {
  if (res.writableEnded || res.destroyed) return;
  const payload = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(payload),
  });
  res.end(payload);
}

const server = http.createServer(async (req, res) => {
  req.on('error', () => {});
  res.on('error', () => {});

  const url = new URL(req.url || '/', `http://${HOST}:${PORT}`);
  const pathname = url.pathname;

  if (req.method === 'POST' && pathname === '/reset') {
    await readBody(req);
    resetState();
    sendJson(res, 200, { ok: true });
    return;
  }

  if (req.method === 'GET' && pathname === '/stats') {
    const serializeBuckets = (map) => {
      const out = {};
      for (const [k, v] of map.entries()) {
        out[k] = {
          received: v.received,
          uniqueDelivered: v.uniqueDelivered,
          duplicates: v.duplicates,
          statusCounts: v.statusCounts,
          e2eLatencyMs: summarizeLatencies(v.latencies),
        };
      }
      return out;
    };
    sendJson(res, 200, {
      totalReceived,
      uniqueEventIds: deliveredEventIds.size,
      duplicateDeliveries,
      statusCounts: overallStatusCounts,
      overallE2eLatencyMs: summarizeLatencies(overallLatencies),
      byRoute: serializeBuckets(routes),
      byTenant: serializeBuckets(tenants),
    });
    return;
  }

  if (req.method === 'POST' && pathname === '/reconcile') {
    const body = await readBody(req);
    let acceptedEventIds = [];
    try {
      const parsed = JSON.parse(body);
      if (Array.isArray(parsed.acceptedEventIds)) {
        acceptedEventIds = parsed.acceptedEventIds;
      }
    } catch {
      sendJson(res, 400, { error: 'Invalid JSON body' });
      return;
    }
    const missing = [];
    let delivered = 0;
    for (const id of acceptedEventIds) {
      if (deliveredEventIds.has(id)) {
        delivered++;
      } else {
        missing.push(id);
      }
    }
    sendJson(res, 200, {
      accepted: acceptedEventIds.length,
      delivered,
      missing: missing.length,
      duplicateDeliveries,
      sampleMissing: missing.slice(0, 10),
    });
    return;
  }

  if (req.method !== 'POST') {
    res.writeHead(404);
    res.end('not found');
    return;
  }

  const rawBody = await readBody(req);
  const receivedAtMs = Date.now();
  const { ts: sentTs, tenant } = extractPayloadMeta(rawBody);
  const latencyMs = sentTs !== null ? receivedAtMs - sentTs : NaN;
  const eventId = req.headers['x-webhook-event-id'] ? String(req.headers['x-webhook-event-id']) : '';

  if (pathname === '/fast' || pathname === '/webhook') {
    const delayMs = Math.max(0, Number(url.searchParams.get('delayMs') || 0));
    const finish = () => {
      recordOutcome(pathname, eventId, 200, latencyMs, tenant);
      if (res.writableEnded || res.destroyed) return;
      res.writeHead(200, { 'Content-Type': 'text/plain', 'Content-Length': 2 });
      res.end('ok');
    };
    if (delayMs > 0) setTimeout(finish, delayMs);
    else finish();
    return;
  }

  if (pathname === '/slow') {
    const delayMs = Math.max(0, Number(url.searchParams.get('delayMs') || 800));
    const timer = setTimeout(() => {
      recordOutcome(pathname, eventId, 200, latencyMs, tenant);
      if (res.writableEnded || res.destroyed) return;
      res.writeHead(200, { 'Content-Type': 'text/plain', 'Content-Length': 7 });
      res.end('slow-ok');
    }, delayMs);
    res.on('close', () => {
      if (!res.writableEnded) clearTimeout(timer);
    });
    return;
  }

  if (pathname === '/flaky') {
    const delayMs = Math.max(0, Number(url.searchParams.get('delayMs') || 50));
    const fail503Rate = Math.min(1, Math.max(0, Number(url.searchParams.get('fail503Rate') || 0.2)));
    const rate429Rate = Math.min(1, Math.max(0, Number(url.searchParams.get('rate429Rate') || 0.1)));
    const r = Math.random();
    let status = 200;
    let body = 'ok';
    const headers = { 'Content-Type': 'text/plain' };
    if (r < fail503Rate) {
      status = 503;
      body = 'unavailable';
    } else if (r < fail503Rate + rate429Rate) {
      status = 429;
      body = 'slow down';
      headers['Retry-After'] = '1';
    }
    headers['Content-Length'] = Buffer.byteLength(body);
    const finish = () => {
      recordOutcome(pathname, eventId, status, latencyMs, tenant);
      if (res.writableEnded || res.destroyed) return;
      res.writeHead(status, headers);
      res.end(body);
    };
    if (delayMs > 0) setTimeout(finish, delayMs);
    else finish();
    return;
  }

  if (pathname === '/trickle') {
    const chunks = Math.max(1, Number(url.searchParams.get('chunks') || 10));
    const intervalMs = Math.max(10, Number(url.searchParams.get('intervalMs') || 200));
    recordOutcome(pathname, eventId, 200, latencyMs, tenant);
    res.writeHead(200, {
      'Content-Type': 'text/plain',
      'Transfer-Encoding': 'chunked',
    });
    let sent = 0;
    const writeChunk = () => {
      if (res.writableEnded || res.destroyed) return false;
      res.write('x');
      sent++;
      if (sent >= chunks) {
        res.end();
        return false;
      }
      return true;
    };
    if (!writeChunk()) return;
    const timer = setInterval(() => {
      if (!writeChunk()) clearInterval(timer);
    }, intervalMs);
    const cleanup = () => clearInterval(timer);
    req.on('close', cleanup);
    res.on('close', cleanup);
    res.on('error', cleanup);
    return;
  }

  res.writeHead(404);
  res.end('unknown route');
});

server.keepAliveTimeout = 65_000;
server.headersTimeout = 66_000;
server.listen(PORT, HOST, () => {
  console.log(`mock-receiver listening on http://${HOST}:${PORT}`);
});
