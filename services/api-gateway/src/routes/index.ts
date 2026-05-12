import type { FastifyInstance } from "fastify";
import { authRoutes } from "./auth.routes.js";
import { workflowRoutes } from "./workflow.routes.js";
import { workersRoutes } from "./workers.routes.js";

export async function registerRoutes(app: FastifyInstance) {
  await app.register(authRoutes, { prefix: "/auth" });
  await app.register(workflowRoutes, { prefix: "/workflows" });
  await app.register(workersRoutes, { prefix: "/workers" });
}
