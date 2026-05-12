import type { FastifyInstance } from "fastify";
import { workflowController } from "../controllers/workflow.controller.js";
import { authenticate } from "../middleware/auth.middleware.js";
import { validateBody, validateParams } from "../middleware/validate.js";
import {
  createWorkflowBodySchema,
  updateWorkflowBodySchema,
  workflowExecutionParamsSchema,
  workflowIdParamsSchema,
} from "../schemas/workflow.schema.js";

export async function workflowRoutes(app: FastifyInstance) {
  app.post(
    "/",
    {
      preHandler: [authenticate, validateBody(createWorkflowBodySchema)],
    },
    workflowController.create,
  );

  app.get("/", { preHandler: [authenticate] }, workflowController.list);

  app.post(
    "/:id/execute",
    {
      preHandler: [authenticate, validateParams(workflowIdParamsSchema)],
    },
    workflowController.execute,
  );

  app.get(
    "/:id/executions/:executionId",
    {
      preHandler: [authenticate, validateParams(workflowExecutionParamsSchema)],
    },
    workflowController.getExecution,
  );

  app.get(
    "/:id",
    {
      preHandler: [authenticate, validateParams(workflowIdParamsSchema)],
    },
    workflowController.getById,
  );

  app.put(
    "/:id",
    {
      preHandler: [
        authenticate,
        validateParams(workflowIdParamsSchema),
        validateBody(updateWorkflowBodySchema),
      ],
    },
    workflowController.update,
  );

  app.delete(
    "/:id",
    {
      preHandler: [authenticate, validateParams(workflowIdParamsSchema)],
    },
    workflowController.remove,
  );
}
