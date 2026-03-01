import http from "k6/http";
import { check, sleep } from "k6";
import { Rate, Trend } from "k6/metrics";

const publishErrors = new Rate("publish_errors");
const publishDuration = new Trend("publish_duration", true);

const BASE_URL = __ENV.BASE_URL || "http://localhost:8080";
const RATE = parseInt(__ENV.RATE || "1000");
const PRE_VUS = parseInt(__ENV.PRE_VUS || "50");
const MAX_VUS = parseInt(__ENV.MAX_VUS || "200");
const DURATION = __ENV.DURATION || "2m";

export const options = {
  scenarios: {
    sustained: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: DURATION,
      preAllocatedVUs: PRE_VUS,
      maxVUs: MAX_VUS,
    },
  },
  thresholds: {
    http_req_duration: ["p(50)<50", "p(95)<100", "p(99)<250"],
    publish_errors: ["rate<0.01"],
  },
};

export function setup() {
  // Create the test topic
  const res = http.post(
    `${BASE_URL}/api/topics`,
    JSON.stringify({ name: "bench-sustained" }),
    { headers: { "Content-Type": "application/json" } }
  );
  check(res, { "topic created": (r) => r.status === 201 || r.status === 409 });
}

export default function () {
  const payload = JSON.stringify({
    topic: "bench-sustained",
    payload: {
      id: `msg-${__VU}-${__ITER}`,
      ts: Date.now(),
      data: "x".repeat(256),
    },
  });

  const res = http.post(`${BASE_URL}/api/publish`, payload, {
    headers: { "Content-Type": "application/json" },
  });

  publishDuration.add(res.timings.duration);
  publishErrors.add(res.status !== 200);

  check(res, {
    "status 200": (r) => r.status === 200,
    "has message_id": (r) => {
      try {
        return JSON.parse(r.body).message_id !== undefined;
      } catch (e) {
        return false;
      }
    },
  });
}

export function teardown() {
  http.del(`${BASE_URL}/api/topics/bench-sustained`);
}
