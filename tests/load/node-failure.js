import http from "k6/http";
import { check, sleep } from "k6";
import { Rate, Trend } from "k6/metrics";

const publishErrors = new Rate("publish_errors");
const recoveryTime = new Trend("recovery_time", true);

const BASE_URL = __ENV.BASE_URL || "http://localhost:8080";

export const options = {
  scenarios: {
    // Continuous publish load throughout the test
    steady_publish: {
      executor: "constant-arrival-rate",
      rate: 500,
      timeUnit: "1s",
      duration: "3m",
      preAllocatedVUs: 30,
      maxVUs: 100,
      exec: "publish",
    },
    // Health checker that monitors recovery
    health_monitor: {
      executor: "constant-vus",
      vus: 1,
      duration: "3m",
      exec: "monitorHealth",
    },
  },
  thresholds: {
    // Allow higher error rate during simulated failures
    publish_errors: ["rate<0.05"],
    http_req_duration: ["p(95)<500"],
  },
};

export function setup() {
  const res = http.post(
    `${BASE_URL}/api/topics`,
    JSON.stringify({ name: "bench-resilience" }),
    { headers: { "Content-Type": "application/json" } }
  );
  check(res, { "topic created": (r) => r.status === 201 || r.status === 409 });

  return { startTime: Date.now() };
}

export function publish() {
  const payload = JSON.stringify({
    topic: "bench-resilience",
    payload: {
      id: `res-${__VU}-${__ITER}`,
      ts: Date.now(),
    },
  });

  const res = http.post(`${BASE_URL}/api/publish`, payload, {
    headers: { "Content-Type": "application/json" },
    timeout: "5s",
  });

  publishErrors.add(res.status !== 200);

  check(res, {
    "status 200": (r) => r.status === 200,
  });
}

export function monitorHealth() {
  const res = http.get(`${BASE_URL}/health`, { timeout: "3s" });

  const healthy = res.status === 200;
  if (!healthy) {
    // Track when we detect an unhealthy state
    console.log(`Health check failed at ${new Date().toISOString()}: status=${res.status}`);
  }

  check(res, { "health ok": (r) => r.status === 200 });
  sleep(1);
}

export function teardown() {
  http.del(`${BASE_URL}/api/topics/bench-resilience`);
}
