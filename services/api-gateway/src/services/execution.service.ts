import type { DagExecutionPlan } from "@orchestrator/shared";
import { obs, startTimer, validateAndPlanDag } from "@orchestrator/shared";
import type { FastifyBaseLogger } from "fastify";
import type { TaskExecution, WorkflowExecution } from "@prisma/client";
import { TASK_QUEUED, WF_EXEC_RUNNING } from "../constants/execution-status.js";
import { AppError, isAppError } from "../lib/http-error.js";
import { prisma } from "../lib/prisma.js";
import { getOrchestratorProducer } from "../kafka/lifecycle.js";
import { taskExecutionRepository } from "../repositories/task-execution.repository.js";
import { workflowExecutionRepository } from "../repositories/workflow-execution.repository.js";
import { workflowRepository } from "../repositories/workflow.repository.js";
import {
  publishReadyTaskQueuedEvents,
  publishWorkflowStarted,
  tryFinalizeWorkflowExecution,
} from "./execution-dispatch.service.js";

export type ExecuteWorkflowResult = {
  execution: WorkflowExecution;
  tasks: TaskExecution[];
  plan: Pick<DagExecutionPlan, "topologicalOrder" | "parallelBatches">;
  mode: "kafka";
  message: string;
};

export class ExecutionService {
  /**
   * Validates the DAG, persists execution + task rows, publishes Kafka events for workers,
   * and returns the current snapshot (execution continues asynchronously via workers + consumers).
   */
  async executeWorkflow(params: {
    workflowId: string;
    ownerId: string;
    correlationId: string;
    log: FastifyBaseLogger;
  }): Promise<ExecuteWorkflowResult> {
    const { workflowId, ownerId, correlationId, log } = params;

    const workflow = await workflowRepository.findByIdAndOwnerId(workflowId, ownerId);
    if (!workflow) {
      throw new AppError("Workflow not found", 404, "WORKFLOW_NOT_FOUND");
    }

    if (workflow.dagDefinition === null || workflow.dagDefinition === undefined) {
      throw new AppError("Workflow has no dagDefinition to execute", 400, "DAG_REQUIRED");
    }

    const dagResult = validateAndPlanDag(workflow.dagDefinition);
    if (!dagResult.ok) {
      throw new AppError("Invalid workflow DAG", 400, "DAG_INVALID", dagResult.errors);
    }

    const plan = dagResult.plan;
    const taskIds = plan.dependencyGraph.nodes;

    log.info(
      {
        ...obs({
          evt: "workflow.execution.validate.ok",
          correlationId,
          workflowId,
        }),
        taskCount: taskIds.length,
        batchCount: plan.parallelBatches.length,
      },
      "DAG validated; dispatching kafka execution",
    );

    let executionId: string | undefined;

    try {
      const execution = await prisma.$transaction(async (tx) => {
        const wfExec = await tx.workflowExecution.create({
          data: {
            workflowId,
            status: WF_EXEC_RUNNING,
            startedAt: new Date(),
            correlationId,
          },
        });
        if (taskIds.length > 0) {
          await tx.taskExecution.createMany({
            data: taskIds.map((taskId) => ({
              workflowExecutionId: wfExec.id,
              taskId,
              status: TASK_QUEUED,
            })),
          });
        }
        return wfExec;
      });

      executionId = execution.id;

      log.info(
        {
          ...obs({
            evt: "workflow.execution.persisted",
            correlationId,
            workflowId,
            workflowExecutionId: execution.id,
          }),
          taskCount: taskIds.length,
        },
        "workflow execution and task rows created",
      );

      const producer = getOrchestratorProducer();

      const kafkaDone = startTimer();
      await publishWorkflowStarted({
        producer,
        log,
        correlationId,
        workflowExecutionId: execution.id,
        workflowId,
      });

      await publishReadyTaskQueuedEvents({
        producer,
        log,
        correlationId,
        workflowExecutionId: execution.id,
        workflowId,
        dagDefinition: workflow.dagDefinition,
      });

      await tryFinalizeWorkflowExecution({
        producer,
        log,
        workflowExecutionId: execution.id,
      });

      log.info(
        obs({
          evt: "workflow.execution.kafka_dispatch.done",
          correlationId,
          workflowExecutionId: execution.id,
          workflowId,
          durationMs: kafkaDone(),
        }),
        "kafka dispatch phase completed",
      );

      const tasks = await taskExecutionRepository.findByExecutionId(execution.id);

      return {
        execution,
        tasks,
        plan: {
          topologicalOrder: plan.topologicalOrder,
          parallelBatches: plan.parallelBatches,
        },
        mode: "kafka",
        message:
          "Execution dispatched to Kafka. Workers will run tasks; this API updates Postgres from task lifecycle events.",
      };
    } catch (err) {
      if (executionId) {
        await workflowExecutionRepository.markFailed(executionId);
      }
      if (isAppError(err)) {
        throw err;
      }
      log.error(
        {
          ...obs({
            evt: "workflow.execution.error",
            correlationId,
            workflowId,
            workflowExecutionId: executionId,
          }),
          err,
        },
        "workflow execution dispatch failed",
      );
      throw err;
    }
  }

  /** Latest stored state for a workflow execution (for polling). Owned workflows only. */
  async getExecutionForOwner(params: {
    ownerId: string;
    workflowId: string;
    executionId: string;
  }): Promise<{ execution: WorkflowExecution; tasks: TaskExecution[] }> {
    const wf = await workflowRepository.findByIdAndOwnerId(params.workflowId, params.ownerId);
    if (!wf) {
      throw new AppError("Workflow not found", 404, "WORKFLOW_NOT_FOUND");
    }

    const row = await prisma.workflowExecution.findFirst({
      where: {
        id: params.executionId,
        workflowId: params.workflowId,
      },
      include: {
        taskExecutions: {
          orderBy: { taskId: "asc" },
        },
      },
    });

    if (!row) {
      throw new AppError("Execution not found", 404, "EXECUTION_NOT_FOUND");
    }

    const { taskExecutions, ...execution } = row;
    return {
      execution,
      tasks: taskExecutions,
    };
  }
}

export const executionService = new ExecutionService();
