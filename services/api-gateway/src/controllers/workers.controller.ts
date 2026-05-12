import type { FastifyReply, FastifyRequest } from "fastify";
import { listWorkerHeartbeats, obs } from "@orchestrator/shared";
import { getRedis } from "../redis/lifecycle.js";

export const workersController = {
  async list(request: FastifyRequest, reply: FastifyReply) {
    const redis = getRedis();
    const workers = await listWorkerHeartbeats(redis);
    request.log.info(
      obs({
        evt: "workers.api.list",
        correlationId: request.correlationId,
        topic: "http",
      }),
      "listed worker heartbeats",
    );
    return reply.send({ workers });
  },
};
