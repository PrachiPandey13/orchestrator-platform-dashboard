import { describe, expect, it } from "vitest";
import { SCHEMA_VERSION, taskDlqEventSchema, nowIso } from "./events.js";

describe("taskDlqEventSchema", () => {
  it("accepts a valid wire payload", () => {
    const occurredAt = nowIso();
    const failedAt = new Date().toISOString();
    const r = taskDlqEventSchema.safeParse({
      schemaVersion: SCHEMA_VERSION,
      occurredAt,
      type: "task.dlq",
      correlationId: "trace-550e8400-e29b-41d4-a716-446655440099",
      workflowExecutionId: "550e8400-e29b-41d4-a716-446655440000",
      workflowId: "550e8400-e29b-41d4-a716-446655440001",
      taskId: "task-a",
      reason: "max_retries_exhausted: boom",
      finalAttempt: 3,
      failedAt,
      originalEventId: "kafka:task.failed:0:42",
    });
    expect(r.success).toBe(true);
  });
});
