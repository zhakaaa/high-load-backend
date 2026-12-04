// k6 load test for SIS 4. Runs inside the cluster as a Job (no port-forward in the path).
// SCENARIO=constant  RATE=<req/s> DURATION=<s>          — fixed arrival rate (cache / failure tests)
// SCENARIO=ramp      PEAK=<req/s>                        — ramp up, hold, ramp down (HPA test)
// SCENARIO=stampede  VUS=<n> ID=<snippet id>             — n clients ask for one cold key at once
// Latency is bucketed every BUCKET seconds so the notebook can plot p95/p99 over time.
import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';

const BASE = __ENV.BASE || 'http://pastebin-api.pastebin.svc.cluster.local';
const SCENARIO = __ENV.SCENARIO || 'constant';
const RATE = Number(__ENV.RATE || 300);
const DURATION = Number(__ENV.DURATION || 60);
const PEAK = Number(__ENV.PEAK || 1050);
const BUCKET = Number(__ENV.BUCKET || 10);
const N_SNIPPETS = 100000, HOT = 200;           // 80 % of reads go to 200 hot snippets
const WRITE_SHARE = 0.05;                       // 1000 reads : 50 writes (SIS 1)

function scenario() {
  if (SCENARIO === 'stampede') {
    const vus = Number(__ENV.VUS || 200);
    return { executor: 'per-vu-iterations', vus, iterations: 1, maxDuration: '30s' };
  }
  if (SCENARIO === 'ramp') {
    return {
      executor: 'ramping-arrival-rate', startRate: 50, timeUnit: '1s', preAllocatedVUs: 300, maxVUs: 1500,
      stages: [
        { target: PEAK, duration: '150s' },
        { target: PEAK, duration: '240s' },
        { target: 50, duration: '60s' },
      ],
    };
  }
  return { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: `${DURATION}s`,
           preAllocatedVUs: 200, maxVUs: 800 };
}

const total = SCENARIO === 'ramp' ? 450 : SCENARIO === 'stampede' ? 30 : DURATION;
const thresholds = {};
for (let b = 0; b <= Math.ceil(total / BUCKET); b++) {
  thresholds[`http_req_duration{bucket:${b}}`] = ['p(99)<600000'];   // only to make k6 keep the sub-metric
  thresholds[`http_req_failed{bucket:${b}}`] = ['rate<2'];
}
thresholds['http_req_duration{op:read}'] = ['p(99)<600000'];
thresholds['http_req_duration{op:write}'] = ['p(99)<600000'];
thresholds['http_req_failed{op:read}'] = ['rate<2'];
thresholds['http_req_failed{op:write}'] = ['rate<2'];

export const options = {
  scenarios: { main: scenario() },
  thresholds,
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
  discardResponseBodies: true,
  noConnectionReuse: false,
};

function snippetId() {
  const n = Math.random() < 0.8 ? 1 + Math.floor(Math.random() * HOT) : 1 + Math.floor(Math.random() * N_SNIPPETS);
  return 'k' + String(n).padStart(7, '0');
}

function uuid4() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
    const r = Math.random() * 16 | 0;
    return (c === 'x' ? r : (r & 0x3 | 0x8)).toString(16);
  });
}

export default function () {
  const bucket = String(Math.floor((Date.now() - exec.scenario.startTime) / 1000 / BUCKET));
  if (SCENARIO === 'stampede') {
    const res = http.get(`${BASE}/v1/snippets/${__ENV.ID}`, { tags: { op: 'read', bucket }, timeout: '5s' });
    check(res, { 'status 200': (r) => r.status === 200 });
    return;
  }
  if (Math.random() < WRITE_SHARE) {
    const body = JSON.stringify({ content: 'x'.repeat(200 + Math.floor(Math.random() * 1800)), ttl_seconds: 3600 });
    const res = http.post(`${BASE}/v1/snippets`, body, {
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': uuid4() },
      tags: { op: 'write', bucket }, timeout: '5s',
    });
    check(res, { 'created': (r) => r.status === 201 });
  } else {
    const res = http.get(`${BASE}/v1/snippets/${snippetId()}`, { tags: { op: 'read', bucket }, timeout: '5s' });
    check(res, { 'read 200': (r) => r.status === 200 });
  }
}

export function handleSummary(data) {
  const out = { scenario: SCENARIO, bucket_s: BUCKET, metrics: {} };
  for (const [name, m] of Object.entries(data.metrics)) {
    if (name.startsWith('http_req_duration') || name.startsWith('http_req_failed') ||
        name === 'http_reqs' || name === 'dropped_iterations' || name === 'vus_max') {
      out.metrics[name] = m.values;
    }
  }
  return { stdout: '\n===SUMMARY===\n' + JSON.stringify(out) + '\n===END===\n' };
}
