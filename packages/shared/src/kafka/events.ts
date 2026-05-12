import { z } from "zod";
import { KAFKA_TOPICS } from "./topics.js";

const uuid = z.string().uuid();
const iso = z.string();
const correlationId = z.string().min(1).max(128);

export const SCHEMA_VERSION = 2 as const;

const base = z.object({
  schemaVersion: z.literal(SCHEMA_VERSION),
  occurredAt: iso,
});

export const workflowStartedEventSchema = base.extend({
  type: z.literal("workflow.started"),
  correlationId,
  workflowExecutionId: uuid,
  workflowId: uuid,
});

export const taskQueuedEventSchema = base.extend({
  type: z.literal("task.queued"),
  correlationId,
  /** Unique id for this enqueue message (distinct from end-to-end correlationId). */
  enqueueId: uuid,
  workflowExecutionId: uuid,
  workflowId: uuid,
  taskId: z.string().min(1).max(512),
});

export const taskStartedEventSchema = base.extend({
  type: z.literal("task.started"),
  correlationId,
  workflowExecutionId: uuid,
  workflowId: uuid,
  taskId: z.string().min(1).max(512),
  workerId: z.string().min(1).max(512),
});

export const taskCompletedEventSchema = base.extend({
  type: z.literal("task.completed"),
  correlationId,
  workflowExecutionId: uuid,
  workflowId: uuid,
  taskId: z.string().min(1).max(512),
});

export const taskFailedEventSchema = base.extend({
  type: z.literal("task.failed"),
  correlationId,
  workflowExecutionId: uuid,
  workflowId: uuid,
  taskId: z.string().min(1).max(512),
  error: z.string().max(8000),
});

export const workflowCompletedEventSchema = base.extend({
  type: z.literal("workflow.completed"),
  correlationId,
  workflowExecutionId: uuid,
  workflowId: uuid,
});

export const workflowFailedEventSchema = base.extend({
  type: z.literal("workflow.failed"),
  correlationId,
  workflowExecutionId: uuid,
  workflowId: uuid,
  reason: z.string().max(8000),
});

export const taskDlqEventSchema = base.extend({
  type: z.literal("task.dlq"),
  correlationId,
  workflowExecutionId: uuid,
  workflowId: uuid,
  taskId: z.string().min(1).max(512),
  reason: z.string().min(1).max(8000),
  finalAttempt: z.number().int().positive(),
  failedAt: iso,
  /** Identifies the source `task.failed` message (e.g. kafka:task.failed:0:12345). */
  originalEventId: z.string().min(1).max(512),
});

export type WorkflowStartedEvent = z.infer<typeof workflowStartedEventSchema>;
export type TaskQueuedEvent = z.infer<typeof taskQueuedEventSchema>;
export type TaskStartedEvent = z.infer<typeof taskStartedEventSchema>;
export type TaskCompletedEvent = z.infer<typeof taskCompletedEventSchema>;
export type TaskFailedEvent = z.infer<typeof taskFailedEventSchema>;
export type WorkflowCompletedEvent = z.infer<typeof workflowCompletedEventSchema>;
export type WorkflowFailedEvent = z.infer<typeof workflowFailedEventSchema>;
export type TaskDlqEvent = z.infer<typeof taskDlqEventSchema>;

export type OrchestratorEvent =
  | WorkflowStartedEvent
  | TaskQueuedEvent
  | TaskStartedEvent
  | TaskCompletedEvent
  | TaskFailedEvent
  | TaskDlqEvent
  | WorkflowCompletedEvent
  | WorkflowFailedEvent;

export function parseJsonEvent(raw: string): unknown {
  return JSON.parse(raw) as unknown;
}

export function safeParseEventByTopic(
  topic: string,
  raw: string,
):
  | { ok: true; event: OrchestratorEvent }
  | { ok: false; error: z.ZodError | Error } {
  let data: unknown;
  try {
    data = parseJsonEvent(raw);
  } catch (e) {
    return { ok: false, error: e instanceof Error ? e : new Error(String(e)) };
  }
  switch (topic) {
    case KAFKA_TOPICS.WORKFLOW_STARTED: {
      const r = workflowStartedEventSchema.safeParse(data);
      return r.success ? { ok: true, event: r.data } : { ok: false, error: r.error };
    }
    case KAFKA_TOPICS.TASK_QUEUED: {
      const r = taskQueuedEventSchema.safeParse(data);
      return r.success ? { ok: true, event: r.data } : { ok: false, error: r.error };
    }
    case KAFKA_TOPICS.TASK_STARTED: {
      const r = taskStartedEventSchema.safeParse(data);
      return r.success ? { ok: true, event: r.data } : { ok: false, error: r.error };
    }
    case KAFKA_TOPICS.TASK_COMPLETED: {
      const r = taskCompletedEventSchema.safeParse(data);
      return r.success ? { ok: true, event: r.data } : { ok: false, error: r.error };
    }
    case KAFKA_TOPICS.TASK_FAILED: {
      const r = taskFailedEventSchema.safeParse(data);
      return r.success ? { ok: true, event: r.data } : { ok: false, error: r.error };
    }
    case KAFKA_TOPICS.TASK_DLQ: {
      const r = taskDlqEventSchema.safeParse(data);
      return r.success ? { ok: true, event: r.data } : { ok: false, error: r.error };
    }
    case KAFKA_TOPICS.WORKFLOW_COMPLETED: {
      const r = workflowCompletedEventSchema.safeParse(data);
      return r.success ? { ok: true, event: r.data } : { ok: false, error: r.error };
    }
    case KAFKA_TOPICS.WORKFLOW_FAILED: {
      const r = workflowFailedEventSchema.safeParse(data);
      return r.success ? { ok: true, event: r.data } : { ok: false, error: r.error };
    }
    default:
      return { ok: false, error: new Error(`Unknown topic: ${topic}`) };
  }
}

export function nowIso(): string {
  return new Date().toISOString();
}

/** Deterministic synthetic correlation for executions created before correlation tracking. */
export function syntheticCorrelationId(workflowExecutionId: string): string {
  return `legacy:${workflowExecutionId}`.slice(0, 128);
}
