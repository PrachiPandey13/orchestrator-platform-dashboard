import "@fastify/jwt";
import "fastify";

declare module "fastify" {
  interface FastifyRequest {
    /** Request correlation trace (also sent as response header x-correlation-id). */
    correlationId: string;
  }
}

declare module "@fastify/jwt" {
  interface FastifyJWT {
    payload: { sub: string; email: string };
    user: { sub: string; email: string };
  }
}
