// k6 load test: enqueue no-op jobs as fast as possible.
// Run: k6 run -e TOTAL=1000000 -e VUS=128 loadtest/enqueue.js
import http from 'k6/http';
import { check } from 'k6';

const TOTAL = parseInt(__ENV.TOTAL || '100000');
const VUS = parseInt(__ENV.VUS || '64');

export const options = {
  discardResponseBodies: true,
  scenarios: {
    enqueue: { executor: 'shared-iterations', vus: VUS, iterations: TOTAL, maxDuration: '30m' },
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

const body = JSON.stringify({ queue: 'bench', handler: 'noop', payload: { n: '1' } });
const params = { headers: { 'Content-Type': 'application/json' } };

export default function () {
  const res = http.post('http://localhost:8080/jobs', body, params);
  const ok = check(res, { 'status is 200': (r) => r.status === 200 });
  if (!ok) console.warn(`status=${res.status} error=${res.error}`);
}
