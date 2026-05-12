import type { FastifyBaseLogger } from "fastify";
import {
  computeRetryBackoffMs,
  getTaskRetryPolicy,
  KAFKA_TOPICS,
  obs,
  safeParseEventByTopic,
  validateAndPlanDag,
  type ConsumerMessageContext,
  type OrchestratorProducer,
} from "@orchestrator/shared";
import { TASK_FAILED, TASK_QUEUED, TASK_SKIPPED } from "../constants/execution-status.js";
import { taskExecutionRepository } from "../repositories/task-execution.repository.js";
import { workflowExecutionRepository } from "../repositories/workflow-execution.repository.js";
import {
  publishReadyTaskQueuedEvents,
  publishTaskDlqEvent,
  publishTaskQueuedEvent,
  tryFinalizeWorkflowExecution,
} from "./execution-dispatch.service.js";

function originalKafkaEventId(ctx: ConsumerMessageContext): string {
  return `kafka:${ctx.topic}:${ctx.partition}:${ctx.offset}`;
}

async function propagateSkipsForFailedDependency(params: {
  workflowExecutionId: string;
  workflowId?: string;
  correlationId?: string;
  dagDefinition: unknown;
  log: FastifyBaseLogger;
}): Promise<void> {
  const { workflowExecutionId, dagDefinition, log, correlationId, workflowId } = params;
  const dag = validateAndPlanDag(dagDefinition);
  if (!dag.ok) return;
  const plan = dag.plan;

  let changed = true;
  while (changed) {
    changed = false;
    const tasks = await taskExecutionRepository.findByExecutionId(workflowExecutionId);
    const map = new Map(tasks.map((t) => [t.taskId, t.status]));

    for (const t of tasks) {
      if (t.status !== TASK_QUEUED) continue;
      const preds = plan.dependencyGraph.predecessors[t.taskId] ?? [];
      const blocked = preds.some((p) => {
        const s = map.get(p);
        return s === TASK_FAILED || s === TASK_SKIPPED;
      });
      if (blocked) {
        const n = await taskExecutionRepository.markSkippedIfQueued(workflowExecutionId, t.taskId);
        if (n > 0) {
          changed = true;
          log.info(
            obs({
              evt: "workflow.execution.task.skipped",
              correlationId,
              workflowExecutionId,
              workflowId,
              taskId: t.taskId,
              retryCount: t.retryCount,
              topic: "logical",
            }),
            "task skipped after dependency failure",
          );
        }
      }
    }
  }
}

export async function handleExecutionKafkaMessage(
  ctx: ConsumerMessageContext,
  deps: { producer: OrchestratorProducer; log: FastifyBaseLogger },
): Promise<void> {
  const { producer, log } = deps;

  if (
    ctx.topic !== KAFKA_TOPICS.TASK_STARTED &&
    ctx.topic !== KAFKA_TOPICS.TASK_COMPLETED &&
    ctx.topic !== KAFKA_TOPICS.TASK_FAILED
  ) {
    return;
  }

  const parsed = safeParseEventByTopic(ctx.topic, ctx.value);
  if (!parsed.ok) {
    const err =
      parsed.error instanceof Error ? parsed.error : new Error(String(parsed.error));
    log.error(
      {
        ...obs({
          evt: "kafka.consume.invalid_payload",
          topic: ctx.topic,
          partition: ctx.partition,
          offset: ctx.offset,
        }),
        err,
      },
      "dropping unparsable kafka message",
    );
    return;
  }

  const event = parsed.event;

  switch (event.type) {
    case "task.started": {
      const applied = await taskExecutionRepository.markRunningFromQueued(
        event.workflowExecutionId,
        event.taskId,
        event.workerId,
      );

      let retryCount: number | undefined;
      const rowAfter = await taskExecutionRepository.findByExecutionAndTaskId(
        event.workflowExecutionId,
        event.taskId,
      );
      retryCount = rowAfter?.retryCount;

      if (applied === 0) {
        log.info(
          obs({
            evt: "kafka.task.started.idempotent_skip",
            correlationId: event.correlationId,
            workflowExecutionId: event.workflowExecutionId,
            workflowId: event.workflowId,
            taskId: event.taskId,
            workerId: event.workerId,
            retryCount,
            topic: ctx.topic,
            partition: ctx.partition,
            offset: ctx.offset,
          }),
          "task.started did not transition (duplicate or task not QUEUED); skipping",
        );
      } else {
        log.info(
          {
            ...obs({
              evt: "kafka.task.started.applied",
              correlationId: event.correlationId,
              workflowExecutionId: event.workflowExecutionId,
              workflowId: event.workflowId,
              taskId: event.taskId,
              workerId: event.workerId,
              retryCount,
              topic: ctx.topic,
              partition: ctx.partition,
              offset: ctx.offset,
            }),
            rowsUpdated: applied,
          },
          "processed task.started",
        );
      }
      return;
    }

    case "task.completed": {
      const completion = await taskExecutionRepository.markCompletedFromQueuedOrRunning(
        event.workflowExecutionId,
        event.taskId,
      );

      if (completion.modified === 0) {
        log.info(
          {
            ...obs({
              evt: "kafka.task.completed.idempotent_skip",
              correlationId: event.correlationId,
              workflowExecutionId: event.workflowExecutionId,
              workflowId: event.workflowId,
              taskId: event.taskId,
              topic: ctx.topic,
              partition: ctx.partition,
              offset: ctx.offset,
            }),
            currentStatus: completion.currentStatusIfUnchanged,
          },
          "duplicate or late task.completed; row already terminal — not publishing downstream task.queued",
        );
        await tryFinalizeWorkflowExecution({
          producer,
          log,
          workflowExecutionId: event.workflowExecutionId,
        });
        return;
      }

      log.info(
        {
          ...obs({
            evt: "kafka.task.completed.applied",
            correlationId: event.correlationId,
            workflowExecutionId: event.workflowExecutionId,
            workflowId: event.workflowId,
            taskId: event.taskId,
            topic: ctx.topic,
            partition: ctx.partition,
            offset: ctx.offset,
          }),
          rowsUpdated: completion.modified,
        },
        "processed task.completed",
      );

      const exec = await workflowExecutionRepository.findByIdWithWorkflow(event.workflowExecutionId);
      if (exec?.workflow?.dagDefinition) {
        await publishReadyTaskQueuedEvents({
          producer,
          log,
          correlationId: event.correlationId,
          workflowExecutionId: event.workflowExecutionId,
          workflowId: exec.workflowId,
          dagDefinition: exec.workflow.dagDefinition,
        });
      }
      await tryFinalizeWorkflowExecution({
        producer,
        log,
        workflowExecutionId: event.workflowExecutionId,
      });
      return;
    }

    case "task.failed": {
      const exec = await workflowExecutionRepository.findByIdWithWorkflow(event.workflowExecutionId);
      if (!exec?.workflow?.dagDefinition) {
        log.warn(
          obs({
            evt: "kafka.task.failed.no_workflow",
            correlationId: event.correlationId,
            workflowExecutionId: event.workflowExecutionId,
            workflowId: event.workflowId,
            taskId: event.taskId,
            topic: ctx.topic,
            partition: ctx.partition,
            offset: ctx.offset,
          }),
          "skip task.failed: workflow or dag missing",
        );
        return;
      }

      const policy = getTaskRetryPolicy(exec.workflow.dagDefinition, event.taskId);
      const result = await taskExecutionRepository.applyFailureWithRetryPolicy({
        workflowExecutionId: event.workflowExecutionId,
        taskId: event.taskId,
        policy,
      });

      if (result.outcome === "noop") {
        log.info(
          {
            ...obs({
              evt: "kafka.task.failed.idempotent_skip",
              correlationId: event.correlationId,
              workflowExecutionId: event.workflowExecutionId,
              workflowId: exec.workflowId,
              taskId: event.taskId,
              retryCount: result.newRetryCount >= 0 ? result.newRetryCount : undefined,
              topic: ctx.topic,
              partition: ctx.partition,
              offset: ctx.offset,
            }),
            noopReason: result.noopReason,
            currentStatus: result.currentStatus,
          },
          "duplicate task.failed or terminal row — not applying retry/DLQ side effects",
        );
        await tryFinalizeWorkflowExecution({
          producer,
          log,
          workflowExecutionId: event.workflowExecutionId,
        });
        return;
      }

      if (result.outcome === "requeued") {
        const backoffMs = computeRetryBackoffMs(policy, result.newRetryCount);
        log.warn(
          {
            ...obs({
              evt: "kafka.task.failed.retry_scheduled",
              correlationId: event.correlationId,
              workflowExecutionId: event.workflowExecutionId,
              workflowId: exec.workflowId,
              taskId: event.taskId,
              retryCount: result.newRetryCount,
              topic: ctx.topic,
              partition: ctx.partition,
              offset: ctx.offset,
            }),
            maxAttempts: policy.maxAttempts,
            backoffMs,
            strategy: policy.strategy,
            errorSummary: event.error.slice(0, 500),
          },
          "task failed; will requeue after backoff",
        );
        setTimeout(() => {
          void (async () => {
            try {
              await publishTaskQueuedEvent({
                producer,
                log,
                correlationId: event.correlationId,
                workflowExecutionId: event.workflowExecutionId,
                workflowId: exec.workflowId,
                taskId: event.taskId,
                retryCount: result.newRetryCount,
              });
              await tryFinalizeWorkflowExecution({
                producer,
                log,
                workflowExecutionId: event.workflowExecutionId,
              });
            } catch (err) {
              log.error(
                {
                  ...obs({
                    evt: "kafka.task.retry.publish_error",
                    correlationId: event.correlationId,
                    workflowExecutionId: event.workflowExecutionId,
                    workflowId: exec.workflowId,
                    taskId: event.taskId,
                    retryCount: result.newRetryCount,
                    topic: KAFKA_TOPICS.TASK_QUEUED,
                  }),
                  err,
                },
                "failed to publish retry task.queued",
              );
            }
          })();
        }, backoffMs);
        await tryFinalizeWorkflowExecution({
          producer,
          log,
          workflowExecutionId: event.workflowExecutionId,
        });
        return;
      }

      log.warn(
        {
          ...obs({
            evt: "kafka.task.failed.terminal",
            correlationId: event.correlationId,
            workflowExecutionId: event.workflowExecutionId,
            workflowId: exec.workflowId,
            taskId: event.taskId,
            retryCount: result.newRetryCount,
            topic: ctx.topic,
            partition: ctx.partition,
            offset: ctx.offset,
          }),
          maxAttempts: policy.maxAttempts,
          errorSummary: event.error.slice(0, 500),
        },
        "task failed; retries exhausted",
      );

      const failedAt = new Date().toISOString();
      const reason = `max_retries_exhausted (maxAttempts=${policy.maxAttempts}): ${event.error}`.slice(
        0,
        8000,
      );
      try {
        await publishTaskDlqEvent({
          producer,
          log,
          correlationId: event.correlationId,
          workflowExecutionId: event.workflowExecutionId,
          workflowId: exec.workflowId,
          taskId: event.taskId,
          reason,
          finalAttempt: result.newRetryCount,
          failedAt,
          originalEventId: originalKafkaEventId(ctx),
        });
      } catch (err) {
        log.error(
          obs({
            evt: "kafka.dlq.publish_error",
            correlationId: event.correlationId,
            workflowExecutionId: event.workflowExecutionId,
            workflowId: exec.workflowId,
            taskId: event.taskId,
            topic: KAFKA_TOPICS.TASK_DLQ,
          }),
          String(err),
        );
      }

      await propagateSkipsForFailedDependency({
        workflowExecutionId: event.workflowExecutionId,
        workflowId: exec.workflowId,
        correlationId: event.correlationId,
        dagDefinition: exec.workflow.dagDefinition,
        log,
      });
      await publishReadyTaskQueuedEvents({
        producer,
        log,
        correlationId: event.correlationId,
        workflowExecutionId: event.workflowExecutionId,
        workflowId: exec.workflowId,
        dagDefinition: exec.workflow.dagDefinition,
      });
      await tryFinalizeWorkflowExecution({
        producer,
        log,
        workflowExecutionId: event.workflowExecutionId,
      });
      return;
    }

    default:
      return;
  }
}
