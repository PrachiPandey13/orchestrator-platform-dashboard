import type { FastifyInstance } from "fastify";
import { workersController } from "../controllers/workers.controller.js";
import { authenticate } from "../middleware/auth.middleware.js";

export async function workersRoutes(app: FastifyInstance) {
  app.get("/", { preHandler: [authenticate] }, workersController.list);
}
