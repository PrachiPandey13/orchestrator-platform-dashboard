#!/usr/bin/env node
/**
 * Local E2E: signup → create DAG (A,B parallel; C depends on A,B) → execute → poll until terminal.
 *
 * Requires: api-gateway + Postgres + Redpanda + worker-service running.
 *
 * Env:
 *   BASE_URL        (default http://127.0.0.1:3000)
 *   POLL_MS         (default 400)
 *   TIMEOUT_MS      (default 120000)
 */

const BASE_URL = process.env.BASE_URL ?? "http://127.0.0.1:3000";
const POLL_MS = Number(process.env.POLL_MS ?? 400);
const TIMEOUT_MS = Number(process.env.TIMEOUT_MS ?? 120_000);

const WF_RUNNING = "RUNNING";
const WF_COMPLETED = "COMPLETED";
const WF_FAILED = "FAILED";

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function request(method, path, { token, json } = {}) {
  const headers = { Accept: "application/json" };
  if (token) headers.Authorization = `Bearer ${token}`;
  if (json !== undefined) {
    headers["Content-Type"] = "application/json";
  }
  const res = await fetch(`${BASE_URL}${path}`, {
    method,
    headers,
    body: json !== undefined ? JSON.stringify(json) : undefined,
  });
  const text = await res.text();
  let data;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = { raw: text };
  }
  return { ok: res.ok, status: res.status, data };
}

async function main() {
  const email = `e2e-${Date.now()}@example.com`;
  const password = "E2ETestPass1!";

  console.log(`BASE_URL=${BASE_URL}`);

  let r = await request("POST", "/auth/signup", {
    json: { email, password, name: "E2E User" },
  });
  if (!r.ok && r.status === 409) {
    r = await request("POST", "/auth/login", { json: { email, password } });
  }
  if (!r.ok) {
    console.error("Auth failed:", r.status, r.data);
    process.exit(1);
  }
  const token = r.data?.token;
  if (!token) {
    console.error("No token in auth response:", r.data);
    process.exit(1);
  }
  console.log("Authenticated.");

  const dagDefinition = {
    name: "e2e-ab-then-c",
    tasks: [
      { taskId: "A" },
      { taskId: "B" },
      { taskId: "C", dependsOn: ["A", "B"] },
    ],
  };

  r = await request("POST", "/workflows", {
    token,
    json: {
      name: "e2e-parallel-dag",
      dagDefinition,
    },
  });
  if (!r.ok) {
    console.error("Create workflow failed:", r.status, r.data);
    process.exit(1);
  }
  const workflowId = r.data?.workflow?.id;
  if (!workflowId) {
    console.error("No workflow id:", r.data);
    process.exit(1);
  }
  console.log("Workflow created:", workflowId);

  r = await request("POST", `/workflows/${workflowId}/execute`, { token });
  if (!r.ok) {
    console.error("Execute failed:", r.status, r.data);
    process.exit(1);
  }
  const executionId = r.data?.execution?.id;
  if (!executionId) {
    console.error("No execution id:", r.data);
    process.exit(1);
  }
  console.log("Execution started:", executionId, `(HTTP ${r.status})`);

  const started = Date.now();
  let snapshot;

  while (Date.now() - started < TIMEOUT_MS) {
    r = await request("GET", `/workflows/${workflowId}/executions/${executionId}`, { token });
    if (!r.ok) {
      console.error("Poll failed:", r.status, r.data);
      process.exit(1);
    }
    snapshot = r.data;
    const wfStatus = snapshot?.execution?.status;
    process.stdout.write(`\rPolling… workflow_execution.status=${wfStatus}${" ".repeat(10)}`);

    if (wfStatus === WF_COMPLETED || wfStatus === WF_FAILED) {
      break;
    }
    if (wfStatus !== WF_RUNNING) {
      break;
    }
    await sleep(POLL_MS);
  }

  console.log("\n");

  if (!snapshot) {
    console.error("No snapshot");
    process.exit(1);
  }

  const wfStatus = snapshot.execution?.status;
  if (wfStatus === WF_RUNNING) {
    console.error(`Timeout after ${TIMEOUT_MS}ms (still ${WF_RUNNING})`);
    console.log(JSON.stringify(snapshot, null, 2));
    process.exit(1);
  }

  console.log("--- workflow_execution ---");
  console.log(
    JSON.stringify(
      {
        id: snapshot.execution?.id,
        status: snapshot.execution?.status,
        startedAt: snapshot.execution?.startedAt,
        completedAt: snapshot.execution?.completedAt,
      },
      null,
      2,
    ),
  );

  console.log("--- task_executions ---");
  for (const t of snapshot.tasks ?? []) {
    console.log(
      JSON.stringify(
        {
          taskId: t.taskId,
          status: t.status,
          workerId: t.workerId,
          startedAt: t.startedAt,
          completedAt: t.completedAt,
        },
        null,
        2,
      ),
    );
  }

  if (wfStatus === WF_FAILED) {
    console.error("Workflow execution FAILED.");
    process.exit(1);
  }
  console.log("Done: workflow COMPLETED.");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
