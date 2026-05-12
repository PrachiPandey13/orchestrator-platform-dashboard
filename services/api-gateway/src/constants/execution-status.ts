/** workflow_executions.status */
export const WF_EXEC_RUNNING = "RUNNING";
export const WF_EXEC_COMPLETED = "COMPLETED";
export const WF_EXEC_FAILED = "FAILED";

/** task_executions.status */
export const TASK_QUEUED = "QUEUED";
export const TASK_RUNNING = "RUNNING";
export const TASK_COMPLETED = "COMPLETED";
export const TASK_FAILED = "FAILED";
/** Downstream task not run because a dependency failed or was skipped. */
export const TASK_SKIPPED = "SKIPPED";

export const TASK_TERMINAL_STATUSES = [
  TASK_COMPLETED,
  TASK_FAILED,
  TASK_SKIPPED,
] as const;
