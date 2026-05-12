import { randomUUID } from "node:crypto";
import type { FastifyBaseLogger } from "fastify";
import {
  KAFKA_TOPICS,
  SCHEMA_VERSION,
  obs,
  nowIso,
  syntheticCorrelationId,
  taskDlqEventSchema,
  validateAndPlanDag,
  type OrchestratorProducer,
} from "@orchestrator/shared";
import {
  TASK_COMPLETED,
  TASK_FAILED,
  TASK_QUEUED,
  TASK_SKIPPED,
  WF_EXEC_COMPLETED,
  WF_EXEC_FAILED,
} from "../constants/execution-status.js";
import { taskExecutionRepository } from "../repositories/task-execution.repository.js";
import { workflowExecutionRepository } from "../repositories/workflow-execution.repository.js";

const TERMINAL_TASK = new Set([
  TASK_COMPLETED,
  TASK_FAILED,
  TASK_SKIPPED,
]);

function resolveCorrelationId(
  persisted: string | null | undefined,
  workflowExecutionId: string,
): string {
  if (persisted && persisted.length > 0) return persisted.slice(0, 128);
  return syntheticCorrelationId(workflowExecutionId);
}

export async function publishWorkflowStarted(params: {
  producer: OrchestratorProducer;
  log: FastifyBaseLogger;
  correlationId: string;
  workflowExecutionId: string;
  workflowId: string;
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
    obs({
      evt: "kafka.dispatch.workflow_started",
      correlationId,
      workflowExecutionId,
      workflowId,
      topic: KAFKA_TOPICS.WORKFLOW_STARTED,
    }),
    "published workflow.started",
  );
}

/** Publishes `task.dlq` after validation. */
export async function publishTaskDlqEvent(params: {
  producer: OrchestratorProducer;
  log: FastifyBaseLogger;
  correlationId: string;
  workflowExecutionId: string;
  workflowId: string;
  taskId: string;
  reason: string;
  finalAttempt: number;
  failedAt: string;
  originalEventId: string;
}): Promise<void> {
  const {
    producer,
    log,
    correlationId,
    workflowExecutionId,
    workflowId,
    taskId,
    reason,
    finalAttempt,
    failedAt,
    originalEventId,
  } = params;

  const occurredAt = nowIso();
  const payload = {
    type: "task.dlq" as const,
    correlationId,
    workflowExecutionId,
    workflowId,
    taskId,
    reason,
    finalAttempt,
    failedAt,
    originalEventId,
  };

  const wireForValidation = { schemaVersion: SCHEMA_VERSION, occurredAt, ...payload };
  const validated = taskDlqEventSchema.safeParse(wireForValidation);
  if (!validated.success) {
    log.error(
      {
        ...obs({
          evt: "kafka.dlq.validation_failed",
          correlationId,
          workflowExecutionId,
          workflowId,
          taskId,
          topic: KAFKA_TOPICS.TASK_DLQ,
        }),
        validationIssues: validated.error.flatten(),
      },
      "task.dlq payload failed schema validation",
    );
    throw new Error("task.dlq schema validation failed");
  }

  log.warn(
    {
      ...obs({
        evt: "kafka.dlq.publishing",
        correlationId,
        workflowExecutionId,
        workflowId,
        taskId,
        topic: KAFKA_TOPICS.TASK_DLQ,
      }),
      finalAttempt,
      failedAt,
      originalEventId,
      reasonSample: reason.length > 200 ? `${reason.slice(0, 200)}…` : reason,
    },
    "publishing task.dlq (dead letter record)",
  );

  await producer.sendJson({
    topic: KAFKA_TOPICS.TASK_DLQ,
    key: workflowExecutionId,
    payload,
  });

  log.info(
    obs({
      evt: "kafka.dlq.published",
      correlationId,
      workflowExecutionId,
      workflowId,
      taskId,
      topic: KAFKA_TOPICS.TASK_DLQ,
    }),
    "task.dlq published",
  );
}

export async function publishReadyTaskQueuedEvents(params: {
  producer: OrchestratorProducer;
  log: FastifyBaseLogger;
  correlationId: string;
  workflowExecutionId: string;
  workflowId: string;
  dagDefinition: unknown;
}): Promise<number> {
  const { producer, log, correlationId, workflowExecutionId, workflowId, dagDefinition } = params;
  const dag = validateAndPlanDag(dagDefinition);
  if (!dag.ok) {
    log.warn(
      obs({
        evt: "kafka.dispatch.dag_invalid",
        correlationId,
        workflowExecutionId,
        workflowId,
        topic: KAFKA_TOPICS.TASK_QUEUED,
      }),
      "skip publish; dag invalid",
    );
    return 0;
  }
  const plan = dag.plan;
  const rows = await taskExecutionRepository.findByExecutionId(workflowExecutionId);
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
      obs({
        evt: "kafka.dispatch.task_queued",
        correlationId,
        workflowExecutionId,
        workflowId,
        taskId,
        retryCount: row.retryCount,
        topic: KAFKA_TOPICS.TASK_QUEUED,
      }),
      "published task.queued",
    );
  }

  return published;
}

export async function publishTaskQueuedEvent(params: {
  producer: OrchestratorProducer;
  log: FastifyBaseLogger;
  correlationId: string;
  workflowExecutionId: string;
  workflowId: string;
  taskId: string;
  retryCount?: number;
}): Promise<void> {
  const { producer, log, correlationId, workflowExecutionId, workflowId, taskId } = params;
  const rows = await taskExecutionRepository.findByExecutionId(workflowExecutionId);
  const row = rows.find((r) => r.taskId === taskId);
  const retryCount = params.retryCount ?? row?.retryCount;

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
  log.info(
    obs({
      evt: "kafka.dispatch.task_queued",
      correlationId,
      workflowExecutionId,
      workflowId,
      taskId,
      retryCount,
      topic: KAFKA_TOPICS.TASK_QUEUED,
    }),
    "published task.queued",
  );
}

export async function tryFinalizeWorkflowExecution(params: {
  producer: OrchestratorProducer;
  log: FastifyBaseLogger;
  workflowExecutionId: string;
}): Promise<void> {
  const { producer, log, workflowExecutionId } = params;

  const exec = await workflowExecutionRepository.findByIdWithWorkflow(workflowExecutionId);
  if (!exec) return;

  const correlationId = resolveCorrelationId(exec.correlationId, workflowExecutionId);

  const tasks = await taskExecutionRepository.findByExecutionId(workflowExecutionId);
  if (tasks.length === 0) {
    const won = await workflowExecutionRepository.finalizeIfStillRunning(
      workflowExecutionId,
      WF_EXEC_COMPLETED,
    );
    if (won) {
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
          evt: "kafka.dispatch.workflow_completed",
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
    const won = await workflowExecutionRepository.finalizeIfStillRunning(
      workflowExecutionId,
      WF_EXEC_COMPLETED,
    );
    if (won) {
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
          evt: "kafka.dispatch.workflow_completed",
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

  const won = await workflowExecutionRepository.finalizeIfStillRunning(
    workflowExecutionId,
    WF_EXEC_FAILED,
  );
  if (won) {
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
        evt: "kafka.dispatch.workflow_failed",
        correlationId,
        workflowExecutionId,
        workflowId: exec.workflowId,
        topic: KAFKA_TOPICS.WORKFLOW_FAILED,
      }),
      "published workflow.failed",
    );
  }
}
