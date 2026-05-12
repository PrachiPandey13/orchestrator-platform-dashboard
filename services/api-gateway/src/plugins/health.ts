import type { FastifyInstance } from "fastify";
import { prisma } from "../lib/prisma.js";
import { getRedis } from "../redis/lifecycle.js";

/** Liveness: process is accepting HTTP without dependency checks */
export async function registerHealthRoutes(app: FastifyInstance): Promise<void> {
  app.get(
    "/health",
    {
      logLevel: "silent",
      schema: {
        hide: true,
        response: {
          200: {
            type: "object",
            properties: {
              status: { type: "string" },
              service: { type: "string" },
              timestamp: { type: "string" },
            },
          },
        },
      },
    },
    async () => ({
      status: "ok",
      service: "api-gateway",
      timestamp: new Date().toISOString(),
    }),
  );

  app.get(
    "/health/ready",
    {
      logLevel: "silent",
      schema: {
        hide: true,
        response: {
          200: {
            type: "object",
            properties: {
              status: { type: "string" },
              checks: { type: "object", additionalProperties: { type: "string" } },
            },
          },
          503: {
            type: "object",
            properties: {
              status: { type: "string" },
              checks: { type: "object", additionalProperties: { type: "string" } },
              error: { type: "string" },
            },
          },
        },
      },
    },
    async (_req, reply) => {
      const checks: Record<string, string> = {};
      try {
        await prisma.$queryRaw`SELECT 1`;
        checks.postgres = "ok";
      } catch (err) {
        checks.postgres = "error";
        reply.code(503);
        return {
          status: "unavailable",
          checks,
          error: err instanceof Error ? err.message : String(err),
        };
      }
      try {
        const pong = await getRedis().ping();
        checks.redis = pong === "PONG" ? "ok" : "unexpected";
        if (checks.redis !== "ok") {
          reply.code(503);
          return { status: "unavailable", checks };
        }
      } catch (err) {
        checks.redis = "error";
        reply.code(503);
        return {
          status: "unavailable",
          checks,
          error: err instanceof Error ? err.message : String(err),
        };
      }
      return { status: "ok", checks };
    },
  );
}
