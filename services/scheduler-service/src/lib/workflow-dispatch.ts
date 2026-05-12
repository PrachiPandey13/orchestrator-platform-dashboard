import { randomUUID } from "node:crypto";
import type { PrismaClient } from "@prisma/client";
import {
  KAFKA_TOPICS,
  obs,
  startTimer,
  syntheticCorrelationId,
  validateAndPlanDag,
  type KafkaLogger,
  type OrchestratorProducer,
} from "@orchestrator/shared";
import {
  TASK_COMPLETED,
  TASK_FAILED,
  TASK_QUEUED,
  TASK_SKIPPED,
  WF_EXEC_COMPLETED,
  WF_EXEC_FAILED,
  WF_EXEC_RUNNING,
} from "../constants/execution-status.js";

const TERMINAL_TASK = new Set([TASK_COMPLETED, TASK_FAILED, TASK_SKIPPED]);

function resolveCorrelationId(persisted: string | null | undefined, workflowExecutionId: string): string {
  if (persisted && persisted.length > 0) return persisted.slice(0, 128);
  return syntheticCorrelationId(workflowExecutionId);
}

async function publishWorkflowStarted(params: {
  producer: OrchestratorProducer;
  log: KafkaLogger;
  correlationId: string;
  workflowExecutionId: string;
  workflowId: string;
  scheduleId?: string;
}): Promise<void> {
  const { producer, log, correlationId, workflowExecutionId, workflowId } = params;
  await producer.sendJson({
    topic: KAFKA_TOPICS.WORKFLOW_STARTED,
    key: workflowExecutionId,
    payload: {
      type: "workflow.started",
      correlationId,
      workflowExecutionId,
      workflowId,
    },
  });
  log.info(
    {
      ...obs({
        evt: "scheduler.kafka.workflow_started",
        correlationId,
        workflowExecutionId,
        workflowId,
        topic: KAFKA_TOPICS.WORKFLOW_STARTED,
      }),
      scheduleId: params.scheduleId,
    },
    "published workflow.started",
  );
}

async function publishReadyTaskQueuedEvents(params: {
  prisma: PrismaClient;
  producer: OrchestratorProducer;
  log: KafkaLogger;
  correlationId: string;
  workflowExecutionId: string;
  workflowId: string;
  dagDefinition: unknown;
  scheduleId?: string;
}): Promise<number> {
  const { prisma, producer, log, correlationId, workflowExecutionId, workflowId, dagDefinition } = params;
  const dag = validateAndPlanDag(dagDefinition);
  if (!dag.ok) {
    log.warn(
      obs({
        evt: "scheduler.kafka.dag_invalid",
        correlationId,
        workflowExecutionId,
        workflowId,
        topic: KAFKA_TOPICS.TASK_QUEUED,
      }),
      "skip task.queued; dag invalid",
    );
    return 0;
  }
  const plan = dag.plan;
  const rows = await prisma.taskExecution.findMany({
    where: { workflowExecutionId },
    orderBy: { taskId: "asc" },
  });
  const byTask = new Map(rows.map((r) => [r.taskId, r]));
  let published = 0;

  for (const taskId of plan.dependencyGraph.nodes) {
    const row = byTask.get(taskId);
    if (!row || row.status !== TASK_QUEUED) continue;
    const preds = plan.dependencyGraph.predecessors[taskId] ?? [];
    const ready = preds.every((p) => byTask.get(p)?.status === TASK_COMPLETED);
    if (!ready) continue;

    await producer.sendJson({
      topic: KAFKA_TOPICS.TASK_QUEUED,
      key: workflowExecutionId,
      payload: {
        type: "task.queued",
        correlationId,
        enqueueId: randomUUID(),
        workflowExecutionId,
        workflowId,
        taskId,
      },
    });
    published += 1;
    log.info(
      {
        ...obs({
          evt: "scheduler.kafka.task_queued",
          correlationId,
          workflowExecutionId,
          workflowId,
          taskId,
          retryCount: row.retryCount,
          topic: KAFKA_TOPICS.TASK_QUEUED,
        }),
        scheduleId: params.scheduleId,
      },
      "published task.queued",
    );
  }

  return published;
}

async function tryFinalizeWorkflowExecution(params: {
  prisma: PrismaClient;
  producer: OrchestratorProducer;
  log: KafkaLogger;
  workflowExecutionId: string;
}): Promise<void> {
  const { prisma, producer, log, workflowExecutionId } = params;

  const exec = await prisma.workflowExecution.findUnique({
    where: { id: workflowExecutionId },
    include: { workflow: true },
  });
  if (!exec?.workflow) return;

  const correlationId = resolveCorrelationId(exec.correlationId, workflowExecutionId);

  const tasks = await prisma.taskExecution.findMany({
    where: { workflowExecutionId },
    orderBy: { taskId: "asc" },
  });

  if (tasks.length === 0) {
    const r = await prisma.workflowExecution.updateMany({
      where: { id: workflowExecutionId, status: WF_EXEC_RUNNING },
      data: { status: WF_EXEC_COMPLETED, completedAt: new Date() },
    });
    if (r.count > 0) {
      await producer.sendJson({
        topic: KAFKA_TOPICS.WORKFLOW_COMPLETED,
        key: workflowExecutionId,
        payload: {
          type: "workflow.completed",
          correlationId,
          workflowExecutionId,
          workflowId: exec.workflowId,
        },
      });
      log.info(
        obs({
          evt: "scheduler.kafka.workflow_completed",
          correlationId,
          workflowExecutionId,
          workflowId: exec.workflowId,
          topic: KAFKA_TOPICS.WORKFLOW_COMPLETED,
        }),
        "published workflow.completed",
      );
    }
    return;
  }

  const allTerminal = tasks.every((t) => TERMINAL_TASK.has(t.status));
  if (!allTerminal) return;

  const allCompleted = tasks.every((t) => t.status === TASK_COMPLETED);
  if (allCompleted) {
    const won = await prisma.workflowExecution.updateMany({
      where: { id: workflowExecutionId, status: WF_EXEC_RUNNING },
      data: { status: WF_EXEC_COMPLETED, completedAt: new Date() },
    });
    if (won.count > 0) {
      await producer.sendJson({
        topic: KAFKA_TOPICS.WORKFLOW_COMPLETED,
        key: workflowExecutionId,
        payload: {
          type: "workflow.completed",
          correlationId,
          workflowExecutionId,
          workflowId: exec.workflowId,
        },
      });
      log.info(
        obs({
          evt: "scheduler.kafka.workflow_completed",
          correlationId,
          workflowExecutionId,
          workflowId: exec.workflowId,
          topic: KAFKA_TOPICS.WORKFLOW_COMPLETED,
        }),
        "published workflow.completed",
      );
    }
    return;
  }

  const won = await prisma.workflowExecution.updateMany({
    where: { id: workflowExecutionId, status: WF_EXEC_RUNNING },
    data: { status: WF_EXEC_FAILED, completedAt: new Date() },
  });
  if (won.count > 0) {
    await producer.sendJson({
      topic: KAFKA_TOPICS.WORKFLOW_FAILED,
      key: workflowExecutionId,
      payload: {
        type: "workflow.failed",
        correlationId,
        workflowExecutionId,
        workflowId: exec.workflowId,
        reason: "one_or_more_tasks_failed_or_skipped",
      },
    });
    log.warn(
      obs({
        evt: "scheduler.kafka.workflow_failed",
        correlationId,
        workflowExecutionId,
        workflowId: exec.workflowId,
        topic: KAFKA_TOPICS.WORKFLOW_FAILED,
      }),
      "published workflow.failed",
    );
  }
}

async function markExecutionFailed(prisma: PrismaClient, id: string): Promise<void> {
  try {
    await prisma.workflowExecution.update({
      where: { id },
      data: { status: WF_EXEC_FAILED, completedAt: new Date() },
    });
  } catch {
    // row may not exist
  }
}

/**
 * Creates a workflow execution, publishes workflow.started and initial task.queued batch (same semantics as manual execute API).
 */
export async function dispatchWorkflowFromSchedule(params: {
  prisma: PrismaClient;
  producer: OrchestratorProducer;
  workflowId: string;
  ownerId: string;
  scheduleId?: string;
  kafkaLog: KafkaLogger;
  log: {
    info: (o: Record<string, unknown>, m?: string) => void;
    warn: (o: Record<string, unknown>, m?: string) => void;
    error: (o: Record<string, unknown>, m?: string) => void;
  };
}): Promise<{ workflowExecutionId: string }> {
  const { prisma, producer, workflowId, ownerId, scheduleId, kafkaLog } = params;
  const { log } = params;
  const correlationId = randomUUID();

  const workflow = await prisma.workflow.findFirst({
    where: { id: workflowId, ownerId },
  });
  if (!workflow) {
    throw Object.assign(new Error("WORKFLOW_NOT_FOUND"), { code: "WORKFLOW_NOT_FOUND" });
  }

  if (workflow.dagDefinition === null || workflow.dagDefinition === undefined) {
    throw Object.assign(new Error("DAG_REQUIRED"), { code: "DAG_REQUIRED" });
  }

  const dagResult = validateAndPlanDag(workflow.dagDefinition);
  if (!dagResult.ok) {
    throw Object.assign(new Error("DAG_INVALID"), { code: "DAG_INVALID", errors: dagResult.errors });
  }

  const plan = dagResult.plan;
  const taskIds = plan.dependencyGraph.nodes;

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
          evt: "scheduler.execution.persisted",
          correlationId,
          workflowExecutionId: execution.id,
          workflowId,
        }),
        taskCount: taskIds.length,
        scheduleId,
      },
      "workflow execution persisted before kafka dispatch",
    );

    const kafkaDone = startTimer();
    await publishWorkflowStarted({
      producer,
      log: kafkaLog,
      correlationId,
      workflowExecutionId: execution.id,
      workflowId,
      scheduleId,
    });

    await publishReadyTaskQueuedEvents({
      prisma,
      producer,
      log: kafkaLog,
      correlationId,
      workflowExecutionId: execution.id,
      workflowId,
      dagDefinition: workflow.dagDefinition,
      scheduleId,
    });

    await tryFinalizeWorkflowExecution({
      prisma,
      producer,
      log: kafkaLog,
      workflowExecutionId: execution.id,
    });

    log.info(
      {
        ...obs({
          evt: "scheduler.execution.kafka_dispatch.done",
          correlationId,
          workflowExecutionId: execution.id,
          workflowId,
          durationMs: kafkaDone(),
        }),
        scheduleId,
      },
      "scheduler kafka dispatch phase completed",
    );

    return { workflowExecutionId: execution.id };
  } catch (err) {
    if (executionId) {
      await markExecutionFailed(prisma, executionId);
    }
    log.error(
      {
        ...obs({
          evt: "scheduler.execution.dispatch_failed",
          correlationId,
          workflowExecutionId: executionId,
          workflowId,
        }),
        scheduleId,
        err,
      },
      "workflow dispatch failed",
    );
    throw err;
  }
}
