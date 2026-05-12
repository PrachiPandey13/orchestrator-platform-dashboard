import swagger from "@fastify/swagger";
import swaggerUi from "@fastify/swagger-ui";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import type { FastifyInstance } from "fastify";
import type { OpenAPIV3 } from "openapi-types";

const specPath = join(
  dirname(fileURLToPath(import.meta.url)),
  "../../openapi/openapi.scheduler.json",
);

export async function registerSchedulerSwagger(app: FastifyInstance) {
  const document = JSON.parse(readFileSync(specPath, "utf8")) as OpenAPIV3.Document;

  await app.register(swagger, {
    mode: "static",
    specification: {
      document,
    },
  });

  await app.register(swaggerUi, {
    routePrefix: "/docs",
    uiConfig: {
      docExpansion: "list",
      deepLinking: true,
      persistAuthorization: true,
    },
  });
}
