import type { Redis } from "ioredis";

/** Prefix for keys; suffix is base64url(workerId) to avoid Redis key character issues. */
export const WORKER_HEARTBEAT_KEY_PREFIX = "orchestrator:worker:hb:";

export type WorkerHeartbeatStatus = "RUNNING" | "STOPPING";

export type WorkerHeartbeatPayload = {
  workerId: string;
  /** ISO 8601 */
  timestamp: string;
  activeTasks: number;
  status: WorkerHeartbeatStatus;
  hostname: string;
};

function keySuffixFromWorkerId(workerId: string): string {
  return Buffer.from(workerId, "utf8").toString("base64url");
}

export function workerHeartbeatKey(workerId: string): string {
  return `${WORKER_HEARTBEAT_KEY_PREFIX}${keySuffixFromWorkerId(workerId)}`;
}

export async function setWorkerHeartbeat(
  redis: Redis,
  payload: WorkerHeartbeatPayload,
  ttlSeconds: number,
): Promise<void> {
  const key = workerHeartbeatKey(payload.workerId);
  await redis.set(key, JSON.stringify(payload), "EX", Math.max(1, ttlSeconds));
}

export async function removeWorkerHeartbeat(redis: Redis, workerId: string): Promise<void> {
  await redis.del(workerHeartbeatKey(workerId));
}

/**
 * Returns all worker heartbeat payloads (SCAN, safe for moderate key counts).
 */
export async function listWorkerHeartbeats(redis: Redis): Promise<WorkerHeartbeatPayload[]> {
  const pattern = `${WORKER_HEARTBEAT_KEY_PREFIX}*`;
  const keys: string[] = [];
  let cursor = "0";
  do {
    const [next, batch] = await redis.scan(cursor, "MATCH", pattern, "COUNT", 128);
    cursor = next;
    keys.push(...batch);
  } while (cursor !== "0");

  if (keys.length === 0) return [];

  const values = await redis.mget(...keys);
  const out: WorkerHeartbeatPayload[] = [];
  for (const v of values) {
    if (!v) continue;
    try {
      const parsed = JSON.parse(v) as WorkerHeartbeatPayload;
      if (
        typeof parsed.workerId === "string" &&
        typeof parsed.timestamp === "string" &&
        typeof parsed.activeTasks === "number" &&
        (parsed.status === "RUNNING" || parsed.status === "STOPPING") &&
        typeof parsed.hostname === "string"
      ) {
        out.push(parsed);
      }
    } catch {
      // skip corrupt values
    }
  }
  out.sort((a, b) => a.workerId.localeCompare(b.workerId));
  return out;
}
