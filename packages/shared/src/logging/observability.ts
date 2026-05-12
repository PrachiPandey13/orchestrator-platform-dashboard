/**
 * Canonical structured log keys for orchestrator services.
 * Omit undefined/null so payloads stay grep-friendly on one line per event.
 */

export type ObservabilityBindings = {
  evt: string;
  svc?: string;
  correlationId?: string;
  workflowExecutionId?: string;
  workflowId?: string;
  taskId?: string;
  workerId?: string;
  retryCount?: number;
  topic?: string;
  partition?: number;
  offset?: string;
  durationMs?: number;
};

const BINDING_KEYS = [
  "svc",
  "correlationId",
  "workflowExecutionId",
  "workflowId",
  "taskId",
  "workerId",
  "retryCount",
  "topic",
  "partition",
  "offset",
  "durationMs",
] as const;

/**
 * Builds a log object with `evt` plus any defined orchestrator bindings.
 */
export function obs(p: ObservabilityBindings): Record<string, unknown> {
  const out: Record<string, unknown> = { evt: p.evt };
  for (const k of BINDING_KEYS) {
    const v = p[k];
    if (v !== undefined && v !== null) {
      out[k] = v;
    }
  }
  return out;
}

/**
 * Extracts standard identifiers from Kafka event payloads (workflow domain).
 */
export function obsFromOrchestratorPayload(
  payload: Record<string, unknown>,
  topic?: string,
): Partial<Omit<ObservabilityBindings, "evt">> {
  const out: Partial<Omit<ObservabilityBindings, "evt">> = {};
  if (topic) out.topic = topic;
  const c = payload.correlationId;
  if (typeof c === "string") out.correlationId = c;
  const we = payload.workflowExecutionId;
  if (typeof we === "string") out.workflowExecutionId = we;
  const wf = payload.workflowId;
  if (typeof wf === "string") out.workflowId = wf;
  const t = payload.taskId;
  if (typeof t === "string") out.taskId = t;
  const w = payload.workerId;
  if (typeof w === "string") out.workerId = w;
  const rc = payload.retryCount;
  if (typeof rc === "number" && Number.isFinite(rc)) out.retryCount = rc;
  return out;
}

export type TimerFn = () => number;

/** Returns elapsed milliseconds since timer creation (performance.now when available). */
export function startTimer(): TimerFn {
  const hrStart = typeof performance?.now === "function" ? performance.now() : null;
  const legacyStart = Date.now();
  return () =>
    hrStart !== null ? Math.round(performance.now() - hrStart) : Math.round(Date.now() - legacyStart);
}

/** Runs `fn`, returning its result alongside wall duration in ms. */
export async function withDuration<T>(fn: () => Promise<T>): Promise<{ durationMs: number; result: T }> {
  const done = startTimer();
  const result = await fn();
  return { durationMs: done(), result };
}
