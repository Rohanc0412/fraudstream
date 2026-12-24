// Load test of POST /score: raises the request rate step by step to TARGET_RPS, then holds it.
//
// The rate does not depend on how fast the API answers, so a slow API shows as latency and as
// dropped iterations, not as a lower load. POST /score stores nothing, so requests can repeat.
//
// Usage: make load-test-api (writes the payloads first). Environment variables: API_URL,
// TARGET_RPS, RAMP and HOLD (durations such as 30s), PAYLOADS (path relative to this file).
import { check } from "k6";
import { SharedArray } from "k6/data";
import http from "k6/http";

const API_URL = __ENV.API_URL || "http://127.0.0.1:8002";
const TARGET_RPS = Number(__ENV.TARGET_RPS || 100);
const PAYLOADS = __ENV.PAYLOADS || "../data/processed/smoke/score_payloads.json";
const DECISIONS = ["approve", "review", "decline"];

const payloads = new SharedArray("payloads", () => JSON.parse(open(PAYLOADS)));

export const options = {
  scenarios: {
    score: {
      executor: "ramping-arrival-rate",
      startRate: 1,
      timeUnit: "1s",
      preAllocatedVUs: 50,
      maxVUs: 200,
      stages: [
        { target: TARGET_RPS, duration: __ENV.RAMP || "30s" },
        { target: TARGET_RPS, duration: __ENV.HOLD || "30s" },
      ],
    },
  },
  thresholds: {
    checks: ["rate>0.99"],
    // Requests that k6 could not send, because every virtual user was still waiting for an answer.
    dropped_iterations: ["rate<1"],
  },
  summaryTrendStats: ["avg", "med", "p(95)", "p(99)", "max"],
};

export default function scoreTransaction() {
  const payload = payloads[Math.floor(Math.random() * payloads.length)];
  const response = http.post(`${API_URL}/score`, JSON.stringify(payload), {
    headers: { "Content-Type": "application/json" },
  });
  check(response, {
    "status is 200": (r) => r.status === 200,
    "answers this transaction": (r) => r.status === 200 && r.json("trans_num") === payload.trans_num,
    "has a decision": (r) => r.status === 200 && DECISIONS.includes(r.json("decision")),
  });
}
