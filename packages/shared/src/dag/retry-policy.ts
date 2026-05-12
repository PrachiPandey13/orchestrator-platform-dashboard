export type RetryStrategy = "fixed" | "exponential";

export interface TaskRetryPolicy {
  maxAttempts: number;
  strategy: RetryStrategy;
  delayMs: number;
}

const DEFAULT_POLICY: TaskRetryPolicy = {
  maxAttempts: 1,
  strategy: "fixed",
  delayMs: 500,
};

function normalizeRetry(raw: unknown): TaskRetryPolicy {
  if (raw === undefined) {
    return { ...DEFAULT_POLICY };
  }
  if (typeof raw === "number") {
    if (!Number.isInteger(raw) || raw < 1) {
      return { ...DEFAULT_POLICY };
    }
    return { maxAttempts: raw, strategy: "fixed", delayMs: DEFAULT_POLICY.delayMs };
  }
  if (typeof raw === "object" && raw !== null && !Array.isArray(raw)) {
    const r = raw as Record<string, unknown>;
    const maxAttempts =
      typeof r.maxAttempts === "number" &&
      Number.isInteger(r.maxAttempts) &&
      r.maxAttempts >= 1
        ? r.maxAttempts
        : DEFAULT_POLICY.maxAttempts;
    const strategy: RetryStrategy =
      r.strategy === "exponential" || r.strategy === "fixed"
        ? r.strategy
        : "fixed";
    const delayMs =
      typeof r.delayMs === "number" &&
      Number.isFinite(r.delayMs) &&
      r.delayMs >= 0
        ? r.delayMs
        : DEFAULT_POLICY.delayMs;
    return { maxAttempts, strategy, delayMs };
  }
  return { ...DEFAULT_POLICY };
}

/**
 * Resolves retry behavior for a task from the DAG document.
 * Missing or unknown task → single attempt (`maxAttempts: 1`).
 * Shorthand `retry: 3` → `maxAttempts: 3`, fixed delay.
 */
export function getTaskRetryPolicy(
  dagDefinition: unknown,
  taskId: string,
): TaskRetryPolicy {
  if (dagDefinition === null || typeof dagDefinition !== "object" || Array.isArray(dagDefinition)) {
    return { ...DEFAULT_POLICY };
  }
  const tasks = (dagDefinition as Record<string, unknown>).tasks;
  if (!Array.isArray(tasks)) {
    return { ...DEFAULT_POLICY };
  }
  for (const item of tasks) {
    if (item === null || typeof item !== "object" || Array.isArray(item)) continue;
    const row = item as Record<string, unknown>;
    if (row.taskId !== taskId) continue;
    return normalizeRetry(row.retry);
  }
  return { ...DEFAULT_POLICY };
}

/**
 * Backoff delay before publishing the next `task.queued` after a failure.
 * `newRetryCount` is the persisted counter value after counting this failure (1-based).
 */
export function computeRetryBackoffMs(
  policy: TaskRetryPolicy,
  newRetryCount: number,
): number {
  const base = policy.delayMs;
  if (policy.strategy === "fixed") {
    return base;
  }
  const exp = Math.max(0, newRetryCount - 1);
  return Math.round(base * Math.pow(2, exp));
}
