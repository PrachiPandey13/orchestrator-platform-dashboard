import "@fastify/jwt";
import "fastify";

declare module "fastify" {
  interface FastifyRequest {
    correlationId: string;
  }
}

declare module "@fastify/jwt" {
  interface FastifyJWT {
    payload: { sub: string; email: string };
    user: { sub: string; email: string };
  }
}
