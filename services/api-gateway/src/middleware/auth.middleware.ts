import type { FastifyReply, FastifyRequest } from "fastify";
import { AppError } from "../lib/http-error.js";

export async function authenticate(
  request: FastifyRequest,
  _reply: FastifyReply,
): Promise<void> {
  try {
    await request.jwtVerify();
  } catch {
    throw new AppError("Invalid or missing token", 401, "UNAUTHORIZED");
  }
}

export function getAuthUserId(request: FastifyRequest): string {
  const user = request.user;
  if (!user?.sub) {
    throw new AppError("Invalid or missing token", 401, "UNAUTHORIZED");
  }
  return user.sub;
}
