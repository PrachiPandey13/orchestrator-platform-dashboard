import cors from "@fastify/cors";
import jwt from "@fastify/jwt";
import Fastify from "fastify";
import type { SchedulerEnv } from "./config/env.js";
import errorHandlerPlugin from "./plugins/error-handler.js";
import correlationPlugin from "./plugins/correlation.plugin.js";
import { registerSchedulerSwagger } from "./plugins/swagger.js";
import { registerHealthRoutes } from "./plugins/health.js";
import { scheduleRoutes } from "./routes/schedule.routes.js";

export async function buildApp(env: SchedulerEnv) {
  const app = Fastify({
    logger: {
      level: env.LOG_LEVEL === "silent" ? "silent" : env.LOG_LEVEL,
      base: { svc: "scheduler-service" },
    },
    requestIdHeader: "x-request-id",
    requestIdLogLabel: "reqId",
  });

  await app.register(correlationPlugin);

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
  await registerSchedulerSwagger(app);
  await registerHealthRoutes(app);
  await app.register(scheduleRoutes, { prefix: "/schedules" });

  return app;
}
