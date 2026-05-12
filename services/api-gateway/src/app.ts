import cors from "@fastify/cors";
import jwt from "@fastify/jwt";
import Fastify from "fastify";
import type { Env } from "./config/env.js";
import { prisma } from "./lib/prisma.js";
import { startKafkaLifecycle } from "./kafka/lifecycle.js";
import { startRedisLifecycle } from "./redis/lifecycle.js";
import errorHandlerPlugin from "./plugins/error-handler.js";
import correlationPlugin from "./plugins/correlation.plugin.js";
import { registerGatewaySwagger } from "./plugins/swagger.js";
import { registerHealthRoutes } from "./plugins/health.js";
import { registerRoutes } from "./routes/index.js";

export async function buildApp(env: Env) {
  const app = Fastify({
    logger: {
      level: env.LOG_LEVEL === "silent" ? "silent" : env.LOG_LEVEL,
      base: { svc: "api-gateway" },
    },
    requestIdHeader: "x-request-id",
    requestIdLogLabel: "reqId",
    disableRequestLogging: false,
  });

  await app.register(correlationPlugin);

  app.addHook("onClose", async () => {
    await prisma.$disconnect();
  });

  app.addHook("onRequest", async (request) => {
    if (request.url.startsWith("/health")) {
      return;
    }
    request.log.info(
      {
        evt: "http.request",
        method: request.method,
        url: request.url,
        reqId: request.id,
        correlationId: request.correlationId,
        topic: "http",
      },
      "incoming request",
    );
  });

  app.addHook("onResponse", async (request, reply) => {
    if (request.url.startsWith("/health")) {
      return;
    }
    request.log.info(
      {
        evt: "http.response",
        method: request.method,
        url: request.url,
        statusCode: reply.statusCode,
        reqId: request.id,
        correlationId: request.correlationId,
        durationMs: reply.elapsedTime,
        topic: "http",
      },
      "request completed",
    );
  });

  await app.register(cors, { origin: true });
  await app.register(jwt, {
    secret: env.JWT_SECRET,
    sign: { expiresIn: "7d" },
  });
  await app.register(errorHandlerPlugin);
  await registerGatewaySwagger(app);
  await startRedisLifecycle(app, env);
  await registerHealthRoutes(app);
  await registerRoutes(app);
  await startKafkaLifecycle(app, env);

  return app;
}
