/**
 * Verifies DB-backed idempotency for task completion/failure updates.
 *
 * Requires DATABASE_URL and applied migrations. Does not need Kafka or the HTTP server.
 *
 *   cd services/api-gateway
 *   npx tsx scripts/verify-task-event-idempotency.ts
 */

import bcrypt from "bcryptjs";
import { PrismaClient } from "@prisma/client";
import type { TaskRetryPolicy } from "@orchestrator/shared";
import { taskExecutionRepository } from "../src/repositories/task-execution.repository.js";

const prisma = new PrismaClient();

async function main() {
  if (!process.env.DATABASE_URL) {
    console.error("Set DATABASE_URL (PostgreSQL).");
    process.exit(1);
  }

  const email = `idemp-${Date.now()}@verify.local`;
  const passwordHash = await bcrypt.hash("verify-only", 8);

  const user = await prisma.user.create({
    data: {
      email,
      passwordHash,
      role: "USER",
    },
  });

  const workflow = await prisma.workflow.create({
    data: {
      ownerId: user.id,
      name: "idempotency-verify",
      dagDefinition: {
        tasks: [{ taskId: "t1", retry: 1 }],
      } as object,
    },
  });

  const execution = await prisma.workflowExecution.create({
    data: {
      workflowId: workflow.id,
      status: "RUNNING",
      startedAt: new Date(),
    },
  });

  await prisma.taskExecution.create({
    data: {
      workflowExecutionId: execution.id,
      taskId: "t1",
      status: "QUEUED",
      retryCount: 0,
    },
  });

  const policyOneShot: TaskRetryPolicy = {
    maxAttempts: 1,
    strategy: "fixed",
    delayMs: 10,
  };

  console.log("--- duplicate task.completed ---");
  const c1 = await taskExecutionRepository.markCompletedFromQueuedOrRunning(
    execution.id,
    "t1",
  );
  const c2 = await taskExecutionRepository.markCompletedFromQueuedOrRunning(
    execution.id,
    "t1",
  );
  if (c1.modified !== 1 || c2.modified !== 0) {
    throw new Error(
      `expected completion first apply=1 second=0, got ${c1.modified} and ${c2.modified}`,
    );
  }
  if (c2.currentStatusIfUnchanged !== "COMPLETED") {
    throw new Error(`expected second read COMPLETED, got ${c2.currentStatusIfUnchanged}`);
  }
  console.log("OK: second task.completed was no-op");

  console.log("--- duplicate terminal task.failed (exhausted retries) ---");
  await prisma.taskExecution.updateMany({
    where: {
      workflowExecutionId: execution.id,
      taskId: "t1",
    },
    data: {
      status: "QUEUED",
      retryCount: 0,
      completedAt: null,
      startedAt: null,
      workerId: null,
    },
  });

  const f1 = await taskExecutionRepository.applyFailureWithRetryPolicy({
    workflowExecutionId: execution.id,
    taskId: "t1",
    policy: policyOneShot,
  });
  const f2 = await taskExecutionRepository.applyFailureWithRetryPolicy({
    workflowExecutionId: execution.id,
    taskId: "t1",
    policy: policyOneShot,
  });

  if (f1.outcome !== "terminal_failed" || f2.outcome !== "noop") {
    throw new Error(
      `expected terminal_failed then noop, got ${f1.outcome} and ${f2.outcome}`,
    );
  }
  if (f2.outcome !== "noop" || f2.noopReason !== "already_terminal") {
    throw new Error(`expected noop already_terminal, got ${JSON.stringify(f2)}`);
  }
  console.log("OK: second task.failed noop (terminal)");

  console.log("--- task_execution unique constraint (no duplicate rows) ---");
  let threw = false;
  try {
    await prisma.taskExecution.create({
      data: {
        workflowExecutionId: execution.id,
        taskId: "t1",
        status: "QUEUED",
      },
    });
  } catch {
    threw = true;
  }
  if (!threw) {
    throw new Error("expected unique violation on duplicate workflowExecutionId+taskId");
  }
  console.log("OK: unique constraint blocks duplicate task rows");

  await prisma.user.delete({ where: { id: user.id } });
  console.log("All idempotency checks passed.");
}

main()
  .catch((e) => {
    console.error(e);
    process.exit(1);
  })
  .finally(async () => {
    await prisma.$disconnect();
  });
