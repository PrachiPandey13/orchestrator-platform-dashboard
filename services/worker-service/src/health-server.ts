import { createServer, type IncomingMessage, type Server } from "node:http";
import type { Redis } from "ioredis";
import type { WorkerEnv } from "./config/env.js";

export type HealthServerControls = {
  setDependenciesReady(ok: boolean): void;
  close(): Promise<void>;
};

/** Minimal HTTP endpoint for orchestrator probes (Docker / load balancers). */
export function startHealthHttpServer(params: {
  env: WorkerEnv;
  redis: Redis;
  isConsumerConnected: () => boolean;
  logWarn: (msg: string, err?: unknown) => void;
  onListening?: () => void;
}): HealthServerControls {
  let depsReady = false;
  let serverRef: Server | null = null;

  const controls: HealthServerControls = {
    setDependenciesReady(ok: boolean) {
      depsReady = ok;
    },
    close() {
      return new Promise<void>((resolve, reject) => {
        if (!serverRef) {
          resolve();
          return;
        }
        serverRef.close((err) => {
          serverRef = null;
          err ? reject(err) : resolve();
        });
      });
    },
  };

  serverRef = createServer(async (req: IncomingMessage, res) => {
    const url = req.url?.split("?")[0];
    try {
      if (req.method === "GET" && url === "/health") {
        res.statusCode = 200;
        res.setHeader("content-type", "application/json");
        res.end(
          JSON.stringify({
            status: "ok",
            service: "worker-service",
            timestamp: new Date().toISOString(),
          }),
        );
        return;
      }

      if (req.method === "GET" && url === "/health/ready") {
        const checks: Record<string, string> = {};
        if (!depsReady) {
          checks.bootstrap = "pending";
          res.statusCode = 503;
          res.setHeader("content-type", "application/json");
          res.end(JSON.stringify({ status: "unavailable", checks }));
          return;
        }
        checks.bootstrap = "ok";
        if (!params.isConsumerConnected()) {
          checks.kafka_consumer = "not_connected";
          res.statusCode = 503;
          res.setHeader("content-type", "application/json");
          res.end(JSON.stringify({ status: "unavailable", checks }));
          return;
        }
        checks.kafka_consumer = "ok";
        try {
          await params.redis.ping();
          checks.redis = "ok";
        } catch (err) {
          checks.redis = "error";
          res.statusCode = 503;
          res.setHeader("content-type", "application/json");
          res.end(
            JSON.stringify({
              status: "unavailable",
              checks,
              error: err instanceof Error ? err.message : String(err),
            }),
          );
          return;
        }
        res.statusCode = 200;
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify({ status: "ok", checks }));
        return;
      }

      res.statusCode = 404;
      res.end();
    } catch (err) {
      params.logWarn("health handler error", err);
      res.statusCode = 500;
      res.end();
    }
  });

  serverRef.listen(params.env.HEALTH_PORT, params.env.HEALTH_HOST, () => {
    params.onListening?.();
  });

  return controls;
}
