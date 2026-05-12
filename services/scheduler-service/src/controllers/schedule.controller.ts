import type { FastifyReply, FastifyRequest } from "fastify";
import { obs } from "@orchestrator/shared";
import { prisma } from "../lib/prisma.js";
import { AppError } from "../lib/http-error.js";
import { assertValidCronExpression } from "../lib/cron-validate.js";
import { getAuthUserId } from "../middleware/auth.middleware.js";
import type {
  createScheduleBodySchema,
  scheduleIdParamsSchema,
  updateScheduleBodySchema,
} from "../schemas/schedule.schema.js";
import type { z } from "zod";

type CreateBody = z.infer<typeof createScheduleBodySchema>;
type ScheduleIdParams = z.infer<typeof scheduleIdParamsSchema>;
type UpdateBody = z.infer<typeof updateScheduleBodySchema>;

function mapSchedule(row: {
  id: string;
  ownerId: string;
  workflowId: string;
  cronExpression: string;
  timeZone: string;
  status: string;
  lastTriggeredAt: Date | null;
  createdAt: Date;
  updatedAt: Date;
}) {
  return {
    id: row.id,
    ownerId: row.ownerId,
    workflowId: row.workflowId,
    cronExpression: row.cronExpression,
    timeZone: row.timeZone,
    status: row.status,
    lastTriggeredAt: row.lastTriggeredAt?.toISOString() ?? null,
    createdAt: row.createdAt.toISOString(),
    updatedAt: row.updatedAt.toISOString(),
  };
}

export const scheduleController = {
  async create(request: FastifyRequest, reply: FastifyReply) {
    const ownerId = getAuthUserId(request);
    const body = request.body as CreateBody;
    assertValidCronExpression(body.cronExpression, body.timeZone);

    const workflow = await prisma.workflow.findFirst({
      where: { id: body.workflowId, ownerId },
    });
    if (!workflow) {
      throw new AppError("Workflow not found", 404, "WORKFLOW_NOT_FOUND");
    }

    const row = await prisma.workflowSchedule.create({
      data: {
        ownerId,
        workflowId: body.workflowId,
        cronExpression: body.cronExpression,
        timeZone: body.timeZone,
      },
    });

    request.log.info(
      {
        ...obs({
          evt: "schedules.api.created",
          correlationId: request.correlationId,
          workflowId: row.workflowId,
          topic: "http",
        }),
        scheduleId: row.id,
        ownerId,
      },
      "schedule created",
    );

    return reply.status(201).send({ schedule: mapSchedule(row) });
  },

  async list(request: FastifyRequest, reply: FastifyReply) {
    const ownerId = getAuthUserId(request);
    const rows = await prisma.workflowSchedule.findMany({
      where: { ownerId },
      orderBy: { createdAt: "desc" },
    });
    return reply.send({ schedules: rows.map(mapSchedule) });
  },

  async remove(request: FastifyRequest, reply: FastifyReply) {
    const ownerId = getAuthUserId(request);
    const { id } = request.params as ScheduleIdParams;

    const r = await prisma.workflowSchedule.deleteMany({
      where: { id, ownerId },
    });
    if (r.count === 0) {
      throw new AppError("Schedule not found", 404, "SCHEDULE_NOT_FOUND");
    }

    request.log.info(
      {
        ...obs({
          evt: "schedules.api.deleted",
          correlationId: request.correlationId,
          topic: "http",
        }),
        scheduleId: id,
        ownerId,
      },
      "schedule deleted",
    );
    return reply.status(204).send();
  },

  async updateStatus(request: FastifyRequest, reply: FastifyReply) {
    const ownerId = getAuthUserId(request);
    const { id } = request.params as ScheduleIdParams;
    const body = request.body as UpdateBody;

    const result = await prisma.workflowSchedule.updateMany({
      where: { id, ownerId },
      data: { status: body.status },
    });
    if (result.count === 0) {
      throw new AppError("Schedule not found", 404, "SCHEDULE_NOT_FOUND");
    }

    const updated = await prisma.workflowSchedule.findFirstOrThrow({
      where: { id, ownerId },
    });

    request.log.info(
      {
        ...obs({
          evt: "schedules.api.status_updated",
          correlationId: request.correlationId,
          topic: "http",
        }),
        scheduleId: id,
        ownerId,
        status: body.status,
      },
      "schedule status updated",
    );

    return reply.send({ schedule: mapSchedule(updated) });
  },
};
