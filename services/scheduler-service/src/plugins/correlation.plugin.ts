import { randomUUID } from "node:crypto";
import fp from "fastify-plugin";
import type { FastifyInstance } from "fastify";

/** Same behavior as api-gateway: honor `x-correlation-id`, echo on responses. */
export default fp(async function correlationPlugin(app: FastifyInstance) {
  app.decorateRequest("correlationId", "");
  app.addHook("onRequest", async (request, reply) => {
    const hdr = request.headers["x-correlation-id"];
    const inbound =
      typeof hdr === "string" && hdr.trim().length > 0
        ? hdr.trim().slice(0, 128)
        : typeof hdr === "object" &&
            hdr !== null &&
            Array.isArray(hdr) &&
            typeof hdr[0] === "string" &&
            hdr[0].trim().length > 0
          ? hdr[0].trim().slice(0, 128)
          : null;
    const correlationId =
      inbound ?? (request.id?.length ? String(request.id).slice(0, 128) : randomUUID());
    request.correlationId = correlationId;
    reply.header("x-correlation-id", correlationId);
  });
});
