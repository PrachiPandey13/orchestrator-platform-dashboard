import pino from "pino";
import type { WorkerEnv } from "./config/env.js";

/** JSON logs aligned with scheduler-service / api-gateway (`svc`, `level`, timestamps). */
export type WorkerLogger = pino.Logger;

export function createWorkerLogger(env: WorkerEnv): WorkerLogger {
  return pino({
    level: env.LOG_LEVEL === "silent" ? "silent" : env.LOG_LEVEL,
    base: { svc: "worker-service" },
  });
}
