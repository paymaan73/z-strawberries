// k6 load test: enqueue no-op jobs as fast as possible.
// Run: k6 run -e TOTAL=1000000 -e VUS=128 loadtest/enqueue.js  (-e BASE_URL=http://host:port)
import http from 'k6/http';
import { check } from 'k6';

const TOTAL = parseInt(__ENV.TOTAL || '100000');
const VUS = parseInt(__ENV.VUS || '64');
const BASE = __ENV.BASE_URL || 'http://localhost:8080';

export const options = {
  discardResponseBodies: true,
  scenarios: {
    enqueue: { executor: 'shared-iterations', vus: VUS, iterations: TOTAL, maxDuration: '30m' },
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

const body = JSON.stringify({ queue: 'bench', handler: 'noop', payload: { n: '1' } });
// With API keys on the server: k6 run -e ZSTRAWBERRIES_API_KEY=... loadtest/enqueue.js
const headers = { 'Content-Type': 'application/json' };
if (__ENV.ZSTRAWBERRIES_API_KEY) headers['Authorization'] = `Bearer ${__ENV.ZSTRAWBERRIES_API_KEY}`;
const params = { headers };

export default function () {
  const res = http.post(`${BASE}/jobs`, body, params);
  const ok = check(res, { 'status is 200': (r) => r.status === 200 });
  if (!ok) console.warn(`status=${res.status} error=${res.error}`);
}
