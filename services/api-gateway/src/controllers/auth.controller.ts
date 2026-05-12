import type { User } from "@prisma/client";
import type { FastifyReply, FastifyRequest } from "fastify";
import { getAuthUserId } from "../middleware/auth.middleware.js";
import type { LoginBody, SignupBody } from "../schemas/auth.schema.js";
import { authService } from "../services/auth.service.js";

function toPublicUser(user: User) {
  return {
    id: user.id,
    email: user.email,
    name: user.name,
    role: user.role,
    createdAt: user.createdAt,
  };
}

export const authController = {
  async signup(request: FastifyRequest, reply: FastifyReply) {
    const body = request.body as SignupBody;
    const user = await authService.signup(body);
    const token = await reply.jwtSign({
      sub: user.id,
      email: user.email,
    });
    return reply.status(201).send({
      token,
      user: toPublicUser(user),
    });
  },

  async login(request: FastifyRequest, reply: FastifyReply) {
    const body = request.body as LoginBody;
    const user = await authService.login(body);
    const token = await reply.jwtSign({
      sub: user.id,
      email: user.email,
    });
    return reply.send({
      token,
      user: toPublicUser(user),
    });
  },

  async profile(request: FastifyRequest, reply: FastifyReply) {
    const userId = getAuthUserId(request);
    const user = await authService.getProfile(userId);
    return reply.send({ user: toPublicUser(user) });
  },
};
