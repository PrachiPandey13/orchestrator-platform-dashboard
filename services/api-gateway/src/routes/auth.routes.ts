import type { FastifyInstance } from "fastify";
import { authController } from "../controllers/auth.controller.js";
import { authenticate } from "../middleware/auth.middleware.js";
import { validateBody } from "../middleware/validate.js";
import { loginBodySchema, signupBodySchema } from "../schemas/auth.schema.js";

export async function authRoutes(app: FastifyInstance) {
  app.post(
    "/signup",
    { preHandler: [validateBody(signupBodySchema)] },
    authController.signup,
  );

  app.post(
    "/login",
    { preHandler: [validateBody(loginBodySchema)] },
    authController.login,
  );

  app.get(
    "/profile",
    { preHandler: [authenticate] },
    authController.profile,
  );
}
