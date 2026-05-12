import { Prisma } from "@prisma/client";
import fp from "fastify-plugin";
import type { FastifyInstance } from "fastify";
import { isAppError } from "../lib/http-error.js";

async function errorHandlerPlugin(app: FastifyInstance) {
  app.setErrorHandler((error, request, reply) => {
    if (reply.sent) {
      return;
    }

    if (isAppError(error)) {
      return reply.status(error.statusCode).send({
        statusCode: error.statusCode,
        error: error.message,
        code: error.code,
        ...(error.details !== undefined ? { details: error.details } : {}),
      });
    }

    if (
      error instanceof Prisma.PrismaClientKnownRequestError &&
      error.code === "P2002"
    ) {
      return reply.status(409).send({
        statusCode: 409,
        error: "Conflict",
        code: "UNIQUE_VIOLATION",
        message: "A record with this value already exists",
      });
    }

    const err = error instanceof Error ? error : new Error(String(error));
    request.log.error({ err }, "Unhandled error");
    const statusCode =
      "statusCode" in err && typeof (err as { statusCode?: number }).statusCode === "number"
        ? (err as { statusCode: number }).statusCode
        : 500;
    const message =
      statusCode === 500 && process.env.NODE_ENV === "production"
        ? "Internal Server Error"
        : err.message;

    return reply.status(statusCode >= 400 ? statusCode : 500).send({
      statusCode: statusCode >= 400 ? statusCode : 500,
      error: message,
      code: "INTERNAL_ERROR",
    });
  });
}

export default fp(errorHandlerPlugin, { name: "error-handler" });
