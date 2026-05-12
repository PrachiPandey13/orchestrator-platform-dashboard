/**
 * Distributed stack validation: HTTP health/readiness, then api-gateway E2E workflow script.
 *
 * Prerequisites: Docker infra up, api-gateway + worker-service + scheduler-service running
 * (e.g. `npm run dev:all` from repo root).
 *
 * Env (optional):
 *   GATEWAY_BASE   default http://127.0.0.1:3000
 *   SCHEDULER_BASE default http://127.0.0.1:3001
 *   WORKER_HEALTH  default http://127.0.0.1:9090
 */

import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");

const GATEWAY_BASE = process.env.GATEWAY_BASE ?? "http://127.0.0.1:3000";
const SCHEDULER_BASE = process.env.SCHEDULER_BASE ?? "http://127.0.0.1:3001";
const WORKER_HEALTH = process.env.WORKER_HEALTH ?? "http://127.0.0.1:9090";

const checks = [
  ["api-gateway /health", `${GATEWAY_BASE}/health`],
  ["api-gateway /health/ready", `${GATEWAY_BASE}/health/ready`],
  ["scheduler /health", `${SCHEDULER_BASE}/health`],
  ["scheduler /health/ready", `${SCHEDULER_BASE}/health/ready`],
  ["worker /health", `${WORKER_HEALTH}/health`],
  ["worker /health/ready", `${WORKER_HEALTH}/health/ready`],
];

let failed = false;

for (const [label, url] of checks) {
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(10_000) });
    const text = await res.text();
    if (!res.ok) {
      console.error(`FAIL ${label} HTTP ${res.status}: ${text.slice(0, 300)}`);
      failed = true;
    } else {
      console.log(`OK   ${label} HTTP ${res.status}`);
    }
  } catch (err) {
    console.error(`FAIL ${label}: ${err instanceof Error ? err.message : err}`);
    failed = true;
  }
}

if (failed) {
  console.error("\nHealth checks failed — start infra (`npm run infra:up`) and services (`npm run dev:all`), then retry.");
  process.exit(1);
}

console.log("\nRunning api-gateway E2E (signup → workflow → execute → poll)…\n");

const shell = process.platform === "win32";
const e2e = spawnSync("npm run test:e2e --prefix services/api-gateway", {
  cwd: root,
  stdio: "inherit",
  shell,
});

if (e2e.status !== 0) {
  process.exit(e2e.status ?? 1);
}

console.log("\nvalidate-stack: all checks passed.");
