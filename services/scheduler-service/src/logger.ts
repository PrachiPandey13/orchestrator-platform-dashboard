import pino from "pino";
import type { SchedulerEnv } from "./config/env.js";

export type SchedulerLogger = pino.Logger;

export function createLogger(env: SchedulerEnv): SchedulerLogger {
  return pino({
    level: env.LOG_LEVEL === "silent" ? "silent" : env.LOG_LEVEL,
    base: { svc: "scheduler-service" },
  });
}
