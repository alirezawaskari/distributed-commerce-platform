// Load test for the order-creation path: gateway -> order-service (gRPC
// validation + transactional outbox) -> RabbitMQ -> payment-service ->
// event-processor -> order-service again. Run with:
//
//   k6 run test/load/order_creation.js
//   k6 run --vus 50 --duration 2m test/load/order_creation.js
//
// or via docker: docker run --rm -i --network distributed-commerce_default \
//   -e BASE_URL=http://gateway:8080 grafana/k6 run - < test/load/order_creation.js
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';

const orderCreateDuration = new Trend('order_create_duration');
const orderConfirmed = new Counter('orders_confirmed');
const orderCancelled = new Counter('orders_cancelled');
const orderStuck = new Counter('orders_stuck_pending');

export const options = __ENV.SCENARIO === 'stress'
  ? {
      stages: [
        { duration: '30s', target: 20 },
        { duration: '1m', target: 100 },
        { duration: '30s', target: 0 },
      ],
      thresholds: {
        http_req_failed: ['rate<0.05'],
        order_create_duration: ['p(95)<1000'],
      },
    }
  : {
      vus: 10,
      duration: '30s',
      thresholds: {
        http_req_failed: ['rate<0.05'],
        order_create_duration: ['p(95)<500'],
      },
    };

function createUser() {
  const res = http.post(`${BASE_URL}/api/v1/users`, JSON.stringify({
    email: `loadtest-${uuidv4()}@example.com`,
    full_name: 'Load Test User',
  }), { headers: { 'Content-Type': 'application/json' } });
  check(res, { 'user created': (r) => r.status === 201 });
  return res.json('id');
}

export function setup() {
  // A handful of shared users keeps the users table from growing unbounded
  // across a long run while still exercising real gRPC lookups per order.
  const users = [];
  for (let i = 0; i < 20; i++) {
    users.push(createUser());
  }
  return { users };
}

export default function (data) {
  const userId = data.users[Math.floor(Math.random() * data.users.length)];
  const orderRes = http.post(`${BASE_URL}/api/v1/orders`, JSON.stringify({
    user_id: userId,
    items: [{ sku: 'LOAD-SKU', quantity: 1, price: 9.99 }],
  }), {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': uuidv4(),
    },
  });
  orderCreateDuration.add(orderRes.timings.duration);

  const ok = check(orderRes, {
    'order accepted': (r) => r.status === 201,
  });
  if (!ok) return;

  const orderId = orderRes.json('id');

  // Poll briefly for the saga to settle -- demonstrates eventual consistency
  // under load rather than asserting synchronous confirmation.
  for (let attempt = 0; attempt < 6; attempt++) {
    sleep(0.5);
    const getRes = http.get(`${BASE_URL}/api/v1/orders/${orderId}`);
    if (getRes.status !== 200) continue;
    const status = getRes.json('status');
    if (status === 'confirmed') {
      orderConfirmed.add(1);
      return;
    }
    if (status === 'cancelled') {
      orderCancelled.add(1);
      return;
    }
  }
  orderStuck.add(1);
}
