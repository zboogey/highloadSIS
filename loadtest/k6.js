import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const RATE = Number(__ENV.RATE || 1500);
const ROWS = Number(__ENV.ROWS || 200000);
const USERS = Number(__ENV.USERS || 20000);
const WARM = __ENV.WARM || '1m';
const RAMP = __ENV.RAMP || '2m';
const HOLD = __ENV.HOLD || '4m';
const DOWN = __ENV.DOWN || '1m';

const MIX = { get: 0.70, gallery: 0.15, tag: 0.10, upload: 0.05 };

const TAGS = ['nature', 'city', 'cats', 'food', 'travel', 'art', 'night', 'mountains', 'street', 'portrait',
  'almaty', 'sunset', 'sea', 'dogs', 'architecture', 'winter', 'summer', 'flowers', 'cars', 'music',
  'people', 'sky', 'forest', 'beach', 'snow', 'macro', 'bw', 'film', 'drone', 'sport',
  'coffee', 'books', 'kids', 'wedding', 'fashion', 'abstract', 'minimal', 'retro', 'neon', 'rain'];
for (let i = 1; i <= 260; i++) TAGS.push('tag' + i);

function scenario(fn, share) {
  const r = Math.max(1, Math.round(RATE * share));
  return {
    executor: 'ramping-arrival-rate',
    exec: fn,
    startRate: Math.max(1, Math.round(r * 0.2)),
    timeUnit: '1s',
    preAllocatedVUs: Math.max(10, Math.round(r / 10)),
    maxVUs: Math.max(50, r * 2),
    stages: [
      { target: Math.max(1, Math.round(r * 0.2)), duration: WARM },
      { target: r, duration: RAMP },
      { target: r, duration: HOLD },
      { target: 0, duration: DOWN },
    ],
  };
}

export const options = {
  discardResponseBodies: true,
  scenarios: {
    get: scenario('getImage', MIX.get),
    gallery: scenario('gallery', MIX.gallery),
    tag: scenario('tagFeed', MIX.tag),
    upload: scenario('upload', MIX.upload),
  },
  thresholds: {
    'http_req_duration{op:get}': ['p(99)<100'],
    'http_req_duration{op:gallery}': ['p(99)<200'],
    'http_req_duration{op:tag}': ['p(99)<200'],
    'http_req_duration{op:create}': ['p(99)<500'],
    'http_req_duration{op:complete}': ['p(99)<500'],
    'http_req_failed{op:get}': ['rate<0.01'],
    'http_req_failed{op:gallery}': ['rate<0.01'],
    'http_req_failed{op:tag}': ['rate<0.01'],
    'http_req_failed{op:create}': ['rate<0.01'],
    'http_req_failed{op:complete}': ['rate<0.01'],
  },
  summaryTrendStats: ['avg', 'p(50)', 'p(95)', 'p(99)', 'max'],
};

function skewOwner() {
  return 1 + Math.floor(USERS * Math.pow(Math.random(), 3));
}

function skewTag() {
  return TAGS[Math.floor(300 * Math.pow(Math.random(), 2.5))];
}

function viewer() {
  return String(1 + Math.floor(Math.random() * USERS));
}

const ok = (r) => r.status >= 200 && r.status < 300 || r.status === 404;

export function getImage() {
  const id = 1 + Math.floor(Math.random() * ROWS);
  const r = http.get(`${BASE}/v1/images/${id}`, { headers: { 'X-User-Id': viewer() }, tags: { op: 'get', name: 'GET /v1/images/{id}' }, responseCallback: http.expectedStatuses(200, 404) });
  check(r, { 'get ok': ok });
}

export function gallery() {
  const r = http.get(`${BASE}/v1/users/${skewOwner()}/images`, { headers: { 'X-User-Id': viewer() }, tags: { op: 'gallery', name: 'GET /v1/users/{id}/images' } });
  check(r, { 'gallery ok': ok });
}

export function tagFeed() {
  const r = http.get(`${BASE}/v1/tags/${skewTag()}/images`, { tags: { op: 'tag', name: 'GET /v1/tags/{tag}/images' } });
  check(r, { 'tag ok': ok });
}

export function upload() {
  const owner = skewOwner();
  const key = `k6-${exec.vu.idInTest}-${exec.scenario.iterationInTest}-${Date.now()}`;
  const tags = [skewTag(), skewTag()];
  const body = JSON.stringify({ title: 'k6 upload', content_type: 'image/jpeg', size_bytes: 1500000, tags });
  const c = http.post(`${BASE}/v1/images`, body, {
    headers: { 'X-User-Id': String(owner), 'Idempotency-Key': key, 'Content-Type': 'application/json' },
    tags: { op: 'create', name: 'POST /v1/images' }, responseType: 'text',
  });
  if (!check(c, { 'create ok': (r) => r.status === 201 || r.status === 200 })) {
    return;
  }
  const id = JSON.parse(c.body).image_id;
  const d = http.post(`${BASE}/v1/images/${id}/complete`, null, { headers: { 'X-User-Id': String(owner) }, tags: { op: 'complete', name: 'POST /v1/images/{id}/complete' } });
  check(d, { 'complete ok': (r) => r.status === 202 || r.status === 200 });
}

function metric(data, name) {
  const m = data.metrics[name];
  return m ? m.values : null;
}

export function handleSummary(data) {
  const ops = {};
  for (const op of ['get', 'gallery', 'tag', 'create', 'complete']) {
    const d = metric(data, `http_req_duration{op:${op}}`);
    const f = metric(data, `http_req_failed{op:${op}}`);
    if (d) {
      ops[op] = {
        p50_ms: d['p(50)'], p95_ms: d['p(95)'], p99_ms: d['p(99)'], max_ms: d.max, avg_ms: d.avg,
        error_rate: f ? f.rate : 0,
      };
    }
  }
  const out = {
    rate_target: RATE,
    stages: { warm: WARM, ramp: RAMP, hold: HOLD, down: DOWN },
    http_reqs: metric(data, 'http_reqs'),
    dropped_iterations: metric(data, 'dropped_iterations'),
    ops,
  };
  return { stdout: '\n===K6_SUMMARY_BEGIN===\n' + JSON.stringify(out, null, 2) + '\n===K6_SUMMARY_END===\n' };
}
