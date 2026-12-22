// Load test of the transfer saga, run by make test-load.
//
// Requests transfers at a constant rate and follows each one until its saga is over, so the
// trend saga_duration is the time from POST /transfers to a final state, not only the time of
// the POST. The accounts come from accounts.json, written by the Go driver (load_test.go next to
// this file), which starts the stack with fraud limits the load does not reach.
//
// Settings, all from the environment:
//   BASE_URL      transfer-service, e.g. http://host.docker.internal:8081
//   RATE          transfers started per second (default 20)
//   DURATION      how long transfers are started (default 1m)
//   P95_MS        p95 of saga_duration the run must stay under (default 5000)
//   PER_SOURCE    consecutive transfers from one source before the next one sends (default 5);
//                 with 1 the accounts form a ring, each sending to the next
//   SUMMARY_FILE  where the end-of-test summary is written as JSON
import http from 'k6/http';
import { check, sleep } from 'k6';
import exec from 'k6/execution';
import { Counter, Rate, Trend } from 'k6/metrics';
import { SharedArray } from 'k6/data';

const baseUrl = __ENV.BASE_URL || 'http://host.docker.internal:8081';
const rate = Number(__ENV.RATE || 20);
const duration = __ENV.DURATION || '1m';
const p95 = Number(__ENV.P95_MS || 5000);
const perSource = Number(__ENV.PER_SOURCE || 5);

const sagaTimeoutMs = 60000;
const pollMs = 100;
const finalStates = ['COMPLETED', 'REJECTED', 'REVERSED'];

// An operator token from the driver, when the APIs check tokens: the operator may move
// money from any account
const auth = __ENV.TOKEN ? { Authorization: `Bearer ${__ENV.TOKEN}` } : {};

const accounts = new SharedArray('accounts', () => JSON.parse(open('./accounts.json')));

const sagaDuration = new Trend('saga_duration', true);
const sagaCompleted = new Rate('saga_completed');
const sagaTimedOut = new Counter('saga_timed_out');

export const options = {
  scenarios: {
    transfers: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration,
      preAllocatedVUs: Math.max(50, rate * 5),
      maxVUs: Math.max(200, rate * 20),
    },
  },
  thresholds: {
    saga_duration: [`p(95)<${p95}`],
    saga_completed: ['rate>0.99'],
    saga_timed_out: ['count==0'],
    http_req_failed: ['rate<0.01'],
  },
  summaryTrendStats: ['count', 'min', 'med', 'avg', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

function uuid() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
    const r = (Math.random() * 16) | 0;
    return (c === 'x' ? r : (r & 0x3) | 0x8).toString(16);
  });
}

export default function () {
  // Each iteration has its own number, so each source is used perSource times at most
  const i = exec.scenario.iterationInTest;
  const source = accounts[Math.floor(i / perSource) % accounts.length];
  const destination = accounts[(Math.floor(i / perSource) + 1 + (i % perSource)) % accounts.length];

  const started = Date.now();
  const created = http.post(
    `${baseUrl}/transfers`,
    JSON.stringify({ from: source, to: destination, amount: 100, currency: 'BRL' }),
    {
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': uuid(), ...auth },
      tags: { name: 'POST /transfers' },
    },
  );

  if (!check(created, { 'transfer accepted': (r) => r.status === 202 })) {
    return;
  }

  const id = created.json('transfer_id');

  while (Date.now() - started < sagaTimeoutMs) {
    sleep(pollMs / 1000);

    const current = http.get(`${baseUrl}/transfers/${id}`, { headers: auth, tags: { name: 'GET /transfers/{id}' } });
    const status = current.status === 200 ? current.json('status') : '';

    if (finalStates.includes(status)) {
      sagaDuration.add(Date.now() - started);
      sagaCompleted.add(status === 'COMPLETED');
      return;
    }
  }

  sagaTimedOut.add(1);
  sagaCompleted.add(false);
}

export function handleSummary(data) {
  const out = { stdout: textSummary(data) };
  if (__ENV.SUMMARY_FILE) {
    out[__ENV.SUMMARY_FILE] = JSON.stringify(data, null, 2);
  }
  return out;
}

// textSummary prints the numbers that matter for this test, one per line.
function textSummary(data) {
  const m = data.metrics;
  const value = (name, stat) => (m[name] && m[name].values[stat] !== undefined ? m[name].values[stat] : NaN);
  const lines = [
    '',
    `sagas finished        ${value('saga_duration', 'count')}`,
    `sagas completed       ${(value('saga_completed', 'rate') * 100).toFixed(2)}%`,
    `sagas timed out       ${value('saga_timed_out', 'count') || 0}`,
    `saga duration p50     ${value('saga_duration', 'med').toFixed(0)} ms`,
    `saga duration p95     ${value('saga_duration', 'p(95)').toFixed(0)} ms (threshold ${p95} ms)`,
    `saga duration p99     ${value('saga_duration', 'p(99)').toFixed(0)} ms`,
    `saga duration max     ${value('saga_duration', 'max').toFixed(0)} ms`,
    `http requests failed  ${(value('http_req_failed', 'rate') * 100).toFixed(2)}%`,
    `transfers started/s   ${value('iterations', 'rate').toFixed(2)}`,
    '',
  ];
  return lines.join('\n');
}
