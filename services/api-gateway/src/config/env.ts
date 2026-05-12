import { buildKafkaJsConnectionSubset } from "@orchestrator/shared";
import dotenv from "dotenv";
import { existsSync } from "node:fs";
import { resolve } from "node:path";
import { z } from "zod";

const dotenvPath = resolve(process.cwd(), ".env");
if (existsSync(dotenvPath)) {
  // Make local `.env` authoritative when present (fixes Prisma/cli vs runtime drift and stray OS env).
  dotenv.config({ path: dotenvPath, override: true });
}

function envBool(defaultValue: boolean) {
  return z.preprocess((v) => {
    if (v === undefined || v === "") return defaultValue;
    const s = String(v).toLowerCase().trim();
    if (["false", "0", "no", "off"].includes(s)) return false;
    if (["true", "1", "yes", "on"].includes(s)) return true;
    return defaultValue;
  }, z.boolean());
}

const envSchema = z
  .object({
    NODE_ENV: z.enum(["development", "production", "test"]).default("development"),
    PORT: z.coerce.number().int().positive().default(3000),
    HOST: z.string().min(1).default("0.0.0.0"),
    DATABASE_URL: z
      .string()
      .min(1)
      .refine(
        (v) => v.startsWith("postgresql://") || v.startsWith("postgres://"),
        "DATABASE_URL must be a PostgreSQL connection string",
      ),
    JWT_SECRET: z.string().min(32, "JWT_SECRET must be at least 32 characters"),
    LOG_LEVEL: z
      .enum(["fatal", "error", "warn", "info", "debug", "trace", "silent"])
      .default("info"),
    KAFKA_BROKERS: z.string().default("localhost:9092"),
    KAFKA_CLIENT_ID: z.string().min(1).default("api-gateway"),
    KAFKA_CONSUMER_GROUP: z.string().min(1).default("api-gateway-orchestrator"),
    /** Topic replication factor when creating topics via admin API (single-broker dev = 1) */
    KAFKA_REPLICATION_FACTOR: z.coerce.number().int().positive().max(3).default(1),
    /**
     * When true (default), gateway runs `ensureKafkaTopics` on startup.
     * Set false for managed Kafka where topics are pre-provisioned and ACLs forbid admin create.
     */
    KAFKA_AUTO_CREATE_TOPICS: envBool(true),
    /** TLS to Kafka brokers (required for typical managed Kafka + SASL) */
    KAFKA_SSL: envBool(false),
    /** e.g. plain, scram-sha-256, scram-sha-512 — omit for local plaintext brokers */
    KAFKA_SASL_MECHANISM: z.string().optional(),
    KAFKA_USERNAME: z.string().optional(),
    KAFKA_PASSWORD: z.string().optional(),
    REDIS_URL: z.string().min(1).default("redis://127.0.0.1:6379"),
  })
  .superRefine((data, ctx) => {
    try {
      buildKafkaJsConnectionSubset({
        ssl: data.KAFKA_SSL,
        saslMechanism: data.KAFKA_SASL_MECHANISM,
        username: data.KAFKA_USERNAME,
        password: data.KAFKA_PASSWORD,
      });
    } catch (err) {
      ctx.addIssue({
        code: z.ZodIssueCode.custom,
        message: err instanceof Error ? err.message : String(err),
        path: ["KAFKA_SSL"],
      });
    }
  });

export type Env = z.infer<typeof envSchema>;

export function loadEnv(): Env {
  const parsed = envSchema.safeParse(process.env);
  if (!parsed.success) {
    const flat = parsed.error.flatten();
    console.error("Invalid environment variables:", flat.fieldErrors);
    console.error(parsed.error.issues.map((i) => `${i.path.join(".")}: ${i.message}`).join("\n"));
    process.exit(1);
  }
  return parsed.data;
}
