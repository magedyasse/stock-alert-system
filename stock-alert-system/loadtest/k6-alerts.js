// k6 load test for the alert intake path.
//   k6 run -e RATE=200 -e DURATION=30s -e BASE_URL=http://localhost:8000 loadtest/k6-alerts.js
import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8000';

export const options = {
  scenarios: {
    create_alerts: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 200),
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: 50,
      maxVUs: 300,
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<300'],
  },
};

function randInt(min, max) {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

export default function () {
  const body = JSON.stringify({
    user_id: randInt(1, 5000000),
    symbol: `SYM${randInt(1, 5000)}`,
    target_price: randInt(5000, 20000) / 100,
    direction: Math.random() < 0.5 ? 'above' : 'below',
  });

  const res = http.post(`${BASE_URL}/api/alerts`, body, {
    headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
  });

  check(res, { 'alert created (201)': (r) => r.status === 201 });
}
