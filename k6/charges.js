
import http from 'k6/http';
import exec from 'k6/execution';
import { sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const TARGET = __ENV.TARGET || 'http://nginx:80';
const SIMULATOR = __ENV.SIMULATOR || 'http://simulator:9090';
const RATE = Number(__ENV.RATE || 450); // steady 900 at scale 0.5
const DURATION = __ENV.DURATION || '60s';
const WARMUP = __ENV.WARMUP || '30s'; // a fresh JVM is slow until the JIT has warmed up (step 43)
const PROVIDERS = ['provider-a', 'provider-b', 'provider-c'];

const FAULT = __ENV.FAULT ? __ENV.FAULT.split(':') : null;

const SHAPE = __ENV.SHAPE || 'steady';
const SHAPES = {
  steady: () => [[0, 1], [parseFloat(DURATION), 1]],
  ramp: () => [[0, 0.5], [60, 2.5], [120, 0.5]], // past capacity (500/s) at ~1.1x RATE: where does it bend?
  flash: () => [[0, 0.5], [30, 0.5], [31, 5], [61, 5], [62, 0.5], [120, 0.5]], // a quiet day, then 10x of it for 30 s
  daily: () => [[0, 0.2], [30, 0.2], [45, 1], [60, 1.4], [70, 1], [85, 1], [95, 1.6], [105, 1], [120, 0.2]], // 24 h in 120 s: night, lunch, evening peak
  spikes: () => spikes(Number(__ENV.SEED || 1)),
};

const POINTS = SHAPES[SHAPE]();
const MEASURED_S = POINTS[POINTS.length - 1][0];
const PEAK = RATE * Math.max(...POINTS.map(p => p[1]));

// One spike of 2-4x for 2-4 s in every 20 s, at a random moment; seeded, so a rerun gets the same spikes
function spikes(seed) {
  const random = () => ((seed = (seed * 1103515245 + 12345) % 2147483648) / 2147483648);
  const points = [[0, 0.7]];

  // The spikes are generated in windows of 20 seconds, with a random start time and height for each spike. The spikes are added to the points array, which is returned at the end of the function.
  for (let window = 0; window < 120; window += 20) {
    
    const at = window + 2 + Math.floor(random() * 12), height = 2 + 2 * random(), length = 2 + Math.floor(random() * 3);
    
    points.push([at, 0.7], [at + 1, height], [at + 1 + length, height], [at + 2 + length, 0.7]);
  }

  return points.concat([[120, 0.7]]);
}

// Outcomes as the client saw them, measured scenario only; the API's status code says which (as Main maps them)
const STATUS = { 201: 'approved', 402: 'declined', 502: 'failed', 202: 'unknown', 429: 'throttled' };
const counts = Object.fromEntries(['approved', 'declined', 'failed', 'unknown', 'throttled', 'rejected', 'no_answer'].map(o => [o, new Counter(o)]));
const approvedAll = new Counter('approved_incl_warmup'); // the ledger is read around the whole test, warm-up included
const checkoutRejected = new Rate('checkout_rejected');
const answeredMs = new Trend('answered_ms', true); // only answers with a real latency: approved, declined, failed
const attempts = new Counter('attempts'); // HTTP requests, retries included: attempts / charges is the amplification

// The retry strategy is determined by the RETRY environment variable. If RETRY is set to 'none', no retries will be attempted. If it is set to 'naive', retries will be attempted immediately without any delay. Otherwise, the pause function calculates a delay based on the Retry-After header or an exponential backoff strategy with some randomness.
const RETRY = __ENV.RETRY || 'none';
const TRIES = 5;
const pause = (attempt, res) => {
  if (RETRY === 'naive') {
    return 0;
  }
  const retryAfter = Number(res.headers['Retry-After'] || 0);
  
  return retryAfter > 0 ? retryAfter * (1 + Math.random()) : Math.random() * Math.min(2, 0.1 * 2 ** attempt);
};

const scenario = (startTime, duration) => ({
  
  executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration, startTime, preAllocatedVUs: 300, maxVUs: 2000,

});

// The measured part follows the shape; VUs ready for the peak, so the first spike isn't spent creating them
const shaped = startTime => ({
  
  executor: 'ramping-arrival-rate', startRate: RATE * POINTS[0][1], timeUnit: '1s', startTime,
  
  stages: POINTS.slice(1).map(([at, x], i) => ({ duration: `${at - POINTS[i][0]}s`, target: Math.round(RATE * x) })),
  
  preAllocatedVUs: Math.max(300, Math.ceil(PEAK * 0.3)), maxVUs: Math.max(2000, Math.ceil(PEAK * 1.5)),

});

export const options = {
  
  scenarios: Object.assign({ warmup: scenario('0s', WARMUP), main: shaped(WARMUP) },
    FAULT ? { fault: { executor: 'shared-iterations', vus: 1, iterations: 1, exec: 'fault', maxDuration: '1h',
                       startTime: `${parseFloat(WARMUP) + Number(FAULT[3])}s` } } : {}),
  summaryTrendStats: ['med', 'p(99)', 'max'],
};

// The providers' books before the test: approvals and double charges (the truth, as in Main)
export function setup() {
  return { run: `k6-${Date.now()}`, approved: ledgerApproved(), doubles: Number(http.get(`${SIMULATOR}/sim/double-charges`).body) };
}

export default function (data) {

  const measured = exec.scenario.name === 'main';
  const batch = Math.random() < 0.5;
  const n = exec.scenario.iterationInTest;
  
  const began = Date.now();
  let outcome, res;

  // One charge, tried up to TRIES times with the same key (step 49), so a retry can never charge twice
  for (let attempt = 0; attempt < (RETRY === 'none' ? 1 : TRIES); attempt++) {
    if (attempt > 0) sleep(pause(attempt, res));
    res = http.post(`${TARGET}/charges`, '{"amountCents":1000}', {
      timeout: '2s',
      headers: {
        'Content-Type': 'application/json', 'Merchant-Id': `k6-${n % 1000}`,
        'Idempotency-Key': `${data.run}-${exec.scenario.name}-${n}`, 'Payment-Priority': batch ? 'batch' : 'interactive',
      },
    });
    if (measured) attempts.add(1);

    // nginx's own error page (instance down) or no response at all: FlowControl never answered
    const json = (res.headers['Content-Type'] || '').includes('json');
    outcome = !json ? 'no_answer' : (STATUS[res.status] || 'rejected');
    if (!['rejected', 'throttled', 'no_answer'].includes(outcome)) break; // nothing was charged only for these: worth another try
  }

  // The outcome is recorded in the appropriate counter, and if it's an approved charge, it's also recorded in the approvedAll counter. If the request was not measured, the function returns early. If it was measured, the outcome is recorded in the counts object, and if it was not a batch request, the checkoutRejected rate is updated based on whether the outcome was rejected or throttled. Finally, if the outcome was one of approved, declined, or failed, the latency of the response is recorded in the answeredMs trend.
  if (outcome === 'approved') {
    approvedAll.add(1);
  }
  
  if (!measured) {
    return;
  }
  counts[outcome].add(1);
  if (!batch)  {
    checkoutRejected.add(outcome === 'rejected' || outcome === 'throttled');
  }
  if (['approved', 'declined', 'failed'].includes(outcome)) {
    answeredMs.add(Date.now() - began); // what the customer waited, retries included
  }
}

// The fault, through the simulator (as Main's faults): on, wait, off
export function fault() {
  
  const [provider, latencyFactor, failureRate, , seconds] = FAULT;
  
  const url = `${SIMULATOR}/sim/${provider}/condition`;
  
  http.put(url, JSON.stringify({ latencyFactor: Number(latencyFactor), failureRate: Number(failureRate) }), { headers: { 'Content-Type': 'application/json' } });
  sleep(Number(seconds));
  http.del(url);
}

// Charges the callers gave up on are still finishing at the simulator (as Main waits 1 s); every provider healthy again, even after an abort
export function teardown() {
  
  PROVIDERS.forEach(p => http.del(`${SIMULATOR}/sim/${p}/condition`));
  sleep(1);
}

// One line with Main's columns, the books read again now
export function handleSummary(data) {
  
  const m = data.metrics;
  
  const n = name => (m[name] ? m[name].values.count : 0);
  
  const answered = ['approved', 'declined', 'failed', 'unknown', 'throttled', 'rejected'].reduce((sum, o) => sum + n(o), 0);
  
  const pct = x => `${(100 * x / Math.max(1, answered)).toFixed(1)}%`;
  
  const seconds = MEASURED_S;
  
  const hidden = ledgerApproved() - data.setup_data.approved - n('approved_incl_warmup');
  
  const doubles = Number(http.get(`${SIMULATOR}/sim/double-charges`).body) - data.setup_data.doubles;
  
  const t = m.answered_ms ? m.answered_ms.values : {};
  
  const line = [
    `k6 ${SHAPE} (RATE ${RATE}/s, peak ${PEAK.toFixed(0)}/s) for ${seconds} s: sent ${answered + n('no_answer')} (${((answered + n('no_answer')) / seconds).toFixed(0)}/s), dropped iterations ${n('dropped_iterations')}`,
    `rejected ${pct(n('rejected') + n('throttled'))}  failed ${pct(n('failed'))}  UNKNOWN ${pct(n('unknown'))}  no answer ${n('no_answer')}`,
    `hidden charges ${hidden} (whole test)  double charges ${doubles}  admitted/s ${((answered - n('throttled')) / seconds).toFixed(0)}`,
    `retry ${RETRY}: attempts ${n('attempts')} (${(n('attempts') / seconds).toFixed(0)}/s), ${(n('attempts') / Math.max(1, answered + n('no_answer'))).toFixed(2)} per charge`,
    `answered P50 ${(t.med || 0).toFixed(0)} ms  P99 ${(t['p(99)'] || 0).toFixed(0)} ms  checkout rejected ${m.checkout_rejected ? (100 * m.checkout_rejected.values.rate).toFixed(1) : 0}%`,
  ].join('\n  ');
  
  return { stdout: line + '\n' };
}

function ledgerApproved() {
  return PROVIDERS.reduce((sum, p) => sum + JSON.parse(http.get(`${SIMULATOR}/sim/${p}/ledger`).body).APPROVED, 0);
}
