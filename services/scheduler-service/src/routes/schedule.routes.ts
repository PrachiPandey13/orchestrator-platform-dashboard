import type { FastifyInstance } from "fastify";
import { scheduleController } from "../controllers/schedule.controller.js";
import { authenticate } from "../middleware/auth.middleware.js";
import { validateBody, validateParams } from "../middleware/validate.js";
import {
  createScheduleBodySchema,
  scheduleIdParamsSchema,
  updateScheduleBodySchema,
} from "../schemas/schedule.schema.js";

export async function scheduleRoutes(app: FastifyInstance) {
  app.post(
    "/",
    { preHandler: [authenticate, validateBody(createScheduleBodySchema)] },
    scheduleController.create,
  );

  app.get("/", { preHandler: [authenticate] }, scheduleController.list);

  app.delete(
    "/:id",
    { preHandler: [authenticate, validateParams(scheduleIdParamsSchema)] },
    scheduleController.remove,
  );

  app.patch(
    "/:id",
    {
      preHandler: [
        authenticate,
        validateParams(scheduleIdParamsSchema),
        validateBody(updateScheduleBodySchema),
      ],
    },
    scheduleController.updateStatus,
  );
}
