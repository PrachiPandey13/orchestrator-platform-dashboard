import type { FastifyInstance } from "fastify";
import type { Redis } from "ioredis";
import { createRedisClient } from "@orchestrator/shared";
import type { Env } from "../config/env.js";

let redisSingleton: Redis | null = null;

export function getRedis(): Redis {
  if (!redisSingleton) {
    throw new Error("Redis client is not initialized");
  }
  return redisSingleton;
}

export async function startRedisLifecycle(app: FastifyInstance, env: Env): Promise<void> {
  const client = createRedisClient({
    url: env.REDIS_URL,
    onError: (err) => {
      app.log.error({ evt: "redis.error", err }, "redis client error");
    },
  });
  await client.ping();
  redisSingleton = client;

  app.log.info({ evt: "redis.connected", url: env.REDIS_URL.replace(/:[^:@]+@/, ":****@") }, "redis connected");

  app.addHook("onClose", async () => {
    app.log.info({ evt: "redis.shutdown" }, "disconnecting redis");
    try {
      await redisSingleton?.quit();
    } catch {
      // ignore
    }
    redisSingleton = null;
  });
}
