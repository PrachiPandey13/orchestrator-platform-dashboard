import { z } from "zod";
import { SCHEDULE_ACTIVE, SCHEDULE_PAUSED } from "../constants/schedule-status.js";

export const createScheduleBodySchema = z.object({
  workflowId: z.string().uuid(),
  cronExpression: z.string().min(1).max(256),
  timeZone: z.string().min(1).max(128).default("UTC"),
});

export const scheduleIdParamsSchema = z.object({
  id: z.string().uuid(),
});

export const updateScheduleBodySchema = z.object({
  status: z.enum([SCHEDULE_ACTIVE, SCHEDULE_PAUSED]),
});
