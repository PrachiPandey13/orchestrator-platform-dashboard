import type { FastifyReply, FastifyRequest } from "fastify";
import { z } from "zod";
import { AppError } from "../lib/http-error.js";

export function validateBody<T extends z.ZodTypeAny>(schema: T) {
  return async (request: FastifyRequest, _reply: FastifyReply): Promise<void> => {
    const parsed = schema.safeParse(request.body);
    if (!parsed.success) {
      throw new AppError("Validation failed", 400, "VALIDATION_ERROR", parsed.error.flatten());
    }
    request.body = parsed.data as z.infer<T>;
  };
}

export function validateParams<T extends z.ZodTypeAny>(schema: T) {
  return async (request: FastifyRequest, _reply: FastifyReply): Promise<void> => {
    const parsed = schema.safeParse(request.params);
    if (!parsed.success) {
      throw new AppError("Validation failed", 400, "VALIDATION_ERROR", parsed.error.flatten());
    }
    request.params = parsed.data as z.infer<T>;
  };
}
