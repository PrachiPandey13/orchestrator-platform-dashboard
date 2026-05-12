import type { Redis } from "ioredis";

export function taskLockKey(workflowExecutionId: string, taskId: string): string {
  return `task-lock:${workflowExecutionId}:${taskId}`;
}

/**
 * Acquire exclusive lock for a task execution. Value must be a unique token; use the same token with {@link releaseTaskLock}.
 */
export async function acquireTaskLock(
  redis: Redis,
  workflowExecutionId: string,
  taskId: string,
  token: string,
  ttlSeconds: number,
): Promise<boolean> {
  const key = taskLockKey(workflowExecutionId, taskId);
  const ttl = Math.max(1, ttlSeconds);
  const r = await redis.set(key, token, "EX", ttl, "NX");
  return r === "OK";
}

const RELEASE_TASK_LOCK_LUA = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
else
  return 0
end
`;

/**
 * Deletes the lock only if its value still equals `token`, so a stale holder cannot remove another worker's lock.
 */
export async function releaseTaskLock(
  redis: Redis,
  workflowExecutionId: string,
  taskId: string,
  token: string,
): Promise<void> {
  const key = taskLockKey(workflowExecutionId, taskId);
  await redis.eval(RELEASE_TASK_LOCK_LUA, 1, key, token);
}
