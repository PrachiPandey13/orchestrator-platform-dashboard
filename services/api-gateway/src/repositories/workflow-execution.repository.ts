import type { WorkflowExecution } from "@prisma/client";
import { prisma } from "../lib/prisma.js";
import {
  WF_EXEC_COMPLETED,
  WF_EXEC_FAILED,
  WF_EXEC_RUNNING,
} from "../constants/execution-status.js";

export class WorkflowExecutionRepository {
  async findById(id: string): Promise<WorkflowExecution | null> {
    return prisma.workflowExecution.findUnique({ where: { id } });
  }

  async findByIdWithWorkflow(executionId: string) {
    return prisma.workflowExecution.findUnique({
      where: { id: executionId },
      include: { workflow: true },
    });
  }

  /**
   * CAS transition RUNNING → terminal. Returns true if this call won the race (emit side-effects once).
   */
  async finalizeIfStillRunning(
    id: string,
    status: typeof WF_EXEC_COMPLETED | typeof WF_EXEC_FAILED,
  ): Promise<boolean> {
    const r = await prisma.workflowExecution.updateMany({
      where: { id, status: WF_EXEC_RUNNING },
      data: {
        status,
        completedAt: new Date(),
      },
    });
    return r.count > 0;
  }

  async updateFinalStatus(
    id: string,
    status: typeof WF_EXEC_COMPLETED | typeof WF_EXEC_FAILED,
  ): Promise<WorkflowExecution> {
    return prisma.workflowExecution.update({
      where: { id },
      data: {
        status,
        completedAt: new Date(),
      },
    });
  }

  async markFailed(id: string): Promise<void> {
    try {
      await prisma.workflowExecution.update({
        where: { id },
        data: {
          status: WF_EXEC_FAILED,
          completedAt: new Date(),
        },
      });
    } catch {
      // execution row may not exist yet
    }
  }
}

export const workflowExecutionRepository = new WorkflowExecutionRepository();
