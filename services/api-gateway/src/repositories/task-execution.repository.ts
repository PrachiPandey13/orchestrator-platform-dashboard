import { Prisma, type TaskExecution } from "@prisma/client";
import type { TaskRetryPolicy } from "@orchestrator/shared";
import { prisma } from "../lib/prisma.js";
import {
  TASK_COMPLETED,
  TASK_FAILED,
  TASK_QUEUED,
  TASK_RUNNING,
  TASK_SKIPPED,
} from "../constants/execution-status.js";

const TASK_TERMINAL_SET = new Set<string>([TASK_COMPLETED, TASK_FAILED, TASK_SKIPPED]);

export type ApplyFailureResult =
  | { outcome: "requeued"; newRetryCount: number }
  | { outcome: "terminal_failed"; newRetryCount: number }
  | {
      outcome: "noop";
      noopReason: "not_found" | "already_terminal";
      newRetryCount: number;
      currentStatus?: string;
    };

export class TaskExecutionRepository {
  async findByExecutionId(workflowExecutionId: string): Promise<TaskExecution[]> {
    return prisma.taskExecution.findMany({
      where: { workflowExecutionId },
      orderBy: { taskId: "asc" },
    });
  }

  async findByExecutionAndTaskId(
    workflowExecutionId: string,
    taskId: string,
  ): Promise<TaskExecution | null> {
    return prisma.taskExecution.findUnique({
      where: {
        workflowExecutionId_taskId: { workflowExecutionId, taskId },
      },
    });
  }

  async getStatusesForTasks(
    workflowExecutionId: string,
    taskIds: readonly string[],
  ): Promise<Map<string, string>> {
    if (taskIds.length === 0) return new Map();
    const rows = await prisma.taskExecution.findMany({
      where: {
        workflowExecutionId,
        taskId: { in: [...taskIds] },
      },
      select: { taskId: true, status: true },
    });
    return new Map(rows.map((r) => [r.taskId, r.status]));
  }

  async markSkipped(
    workflowExecutionId: string,
    taskId: string,
  ): Promise<TaskExecution> {
    return prisma.taskExecution.update({
      where: {
        workflowExecutionId_taskId: { workflowExecutionId, taskId },
      },
      data: {
        status: TASK_SKIPPED,
        completedAt: new Date(),
      },
    });
  }

  async markSkippedIfQueued(
    workflowExecutionId: string,
    taskId: string,
  ): Promise<number> {
    const r = await prisma.taskExecution.updateMany({
      where: {
        workflowExecutionId,
        taskId,
        status: TASK_QUEUED,
      },
      data: {
        status: TASK_SKIPPED,
        completedAt: new Date(),
      },
    });
    return r.count;
  }

  async markRunningFromQueued(
    workflowExecutionId: string,
    taskId: string,
    workerId: string,
  ): Promise<number> {
    const r = await prisma.taskExecution.updateMany({
      where: {
        workflowExecutionId,
        taskId,
        status: TASK_QUEUED,
      },
      data: {
        status: TASK_RUNNING,
        workerId,
        startedAt: new Date(),
      },
    });
    return r.count;
  }

  async markRunning(
    workflowExecutionId: string,
    taskId: string,
    workerId: string,
  ): Promise<TaskExecution> {
    return prisma.taskExecution.update({
      where: {
        workflowExecutionId_taskId: { workflowExecutionId, taskId },
      },
      data: {
        status: TASK_RUNNING,
        workerId,
        startedAt: new Date(),
      },
    });
  }

  async markCompleted(
    workflowExecutionId: string,
    taskId: string,
  ): Promise<TaskExecution> {
    return prisma.taskExecution.update({
      where: {
        workflowExecutionId_taskId: { workflowExecutionId, taskId },
      },
      data: {
        status: TASK_COMPLETED,
        completedAt: new Date(),
      },
    });
  }

  async markCompletedFromRunning(
    workflowExecutionId: string,
    taskId: string,
  ): Promise<number> {
    const r = await prisma.taskExecution.updateMany({
      where: {
        workflowExecutionId,
        taskId,
        status: TASK_RUNNING,
      },
      data: {
        status: TASK_COMPLETED,
        completedAt: new Date(),
      },
    });
    return r.count;
  }

  async markFailed(
    workflowExecutionId: string,
    taskId: string,
  ): Promise<TaskExecution> {
    return prisma.taskExecution.update({
      where: {
        workflowExecutionId_taskId: { workflowExecutionId, taskId },
      },
      data: {
        status: TASK_FAILED,
        completedAt: new Date(),
      },
    });
  }

  async markFailedFromRunning(
    workflowExecutionId: string,
    taskId: string,
  ): Promise<number> {
    const r = await prisma.taskExecution.updateMany({
      where: {
        workflowExecutionId,
        taskId,
        status: TASK_RUNNING,
      },
      data: {
        status: TASK_FAILED,
        completedAt: new Date(),
      },
    });
    return r.count;
  }

  /**
   * Completes a task from QUEUED or RUNNING only. Terminal rows are never updated
   * (idempotent: duplicate `task.completed` returns modified=0 + current status).
   */
  async markCompletedFromQueuedOrRunning(
    workflowExecutionId: string,
    taskId: string,
  ): Promise<{ modified: number; currentStatusIfUnchanged?: string }> {
    const result = await prisma.$executeRaw(
      Prisma.sql`
        UPDATE task_executions
        SET
          status = ${TASK_COMPLETED},
          completed_at = NOW(),
          started_at = COALESCE(started_at, NOW())
        WHERE workflow_execution_id = ${workflowExecutionId}
          AND task_id = ${taskId}
          AND status IN (${TASK_QUEUED}, ${TASK_RUNNING})
      `,
    );
    const modified = Number(result);
    if (modified > 0) {
      return { modified };
    }
    const row = await this.findByExecutionAndTaskId(workflowExecutionId, taskId);
    return { modified: 0, currentStatusIfUnchanged: row?.status };
  }

  /**
   * Marks failed from QUEUED or RUNNING (ordering-safe, same as completed).
   */
  async markFailedFromQueuedOrRunning(
    workflowExecutionId: string,
    taskId: string,
  ): Promise<number> {
    const result = await prisma.$executeRaw(
      Prisma.sql`
        UPDATE task_executions
        SET
          status = ${TASK_FAILED},
          completed_at = NOW(),
          started_at = COALESCE(started_at, NOW())
        WHERE workflow_execution_id = ${workflowExecutionId}
          AND task_id = ${taskId}
          AND status IN (${TASK_QUEUED}, ${TASK_RUNNING})
      `,
    );
    return Number(result);
  }

  /**
   * Records a worker-reported failure: increments retry_count, then either requeues or marks FAILED.
   * Idempotent: duplicate `task.failed` for a terminal row returns noop (no DLQ / skip replay).
   */
  async applyFailureWithRetryPolicy(params: {
    workflowExecutionId: string;
    taskId: string;
    policy: TaskRetryPolicy;
  }): Promise<ApplyFailureResult> {
    const { workflowExecutionId, taskId, policy } = params;

    return prisma.$transaction(async (tx) => {
      const row = await tx.taskExecution.findUnique({
        where: {
          workflowExecutionId_taskId: { workflowExecutionId, taskId },
        },
      });

      if (!row) {
        return {
          outcome: "noop",
          noopReason: "not_found",
          newRetryCount: -1,
        };
      }

      if (TASK_TERMINAL_SET.has(row.status)) {
        return {
          outcome: "noop",
          noopReason: "already_terminal",
          newRetryCount: row.retryCount,
          currentStatus: row.status,
        };
      }

      if (row.status !== TASK_QUEUED && row.status !== TASK_RUNNING) {
        return {
          outcome: "noop",
          noopReason: "already_terminal",
          newRetryCount: row.retryCount,
          currentStatus: row.status,
        };
      }

      const nextRetryCount = row.retryCount + 1;

      if (nextRetryCount < policy.maxAttempts) {
        await tx.taskExecution.update({
          where: { id: row.id },
          data: {
            status: TASK_QUEUED,
            retryCount: nextRetryCount,
            workerId: null,
            startedAt: null,
            completedAt: null,
          },
        });
        return { outcome: "requeued", newRetryCount: nextRetryCount };
      }

      await tx.taskExecution.update({
        where: { id: row.id },
        data: {
          status: TASK_FAILED,
          retryCount: nextRetryCount,
          completedAt: new Date(),
        },
      });

      return { outcome: "terminal_failed", newRetryCount: nextRetryCount };
    });
  }
}

export const taskExecutionRepository = new TaskExecutionRepository();
