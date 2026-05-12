import { buildKafkaJsConnectionSubset } from "@orchestrator/shared";
import dotenv from "dotenv";
import { existsSync } from "node:fs";
import { resolve } from "node:path";
import { z } from "zod";

const dotenvPath = resolve(process.cwd(), ".env");
if (existsSync(dotenvPath)) {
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
    /** Bind address for readiness/liveness HTTP (Docker healthchecks). */
    HEALTH_HOST: z.string().min(1).default("0.0.0.0"),
    HEALTH_PORT: z.coerce.number().int().positive().max(65535).default(9090),
    REDIS_URL: z.string().min(1).default("redis://127.0.0.1:6379"),
    HEARTBEAT_INTERVAL_MS: z.coerce.number().int().positive().default(10_000),
    HEARTBEAT_TTL_SECONDS: z.coerce.number().int().positive().default(45),
    /** Redis task execution lock; must cover max task duration */
    TASK_LOCK_TTL_SECONDS: z.coerce.number().int().positive().default(600),
    KAFKA_BROKERS: z.string().default("localhost:9092"),
    KAFKA_CLIENT_ID: z.string().min(1).default("worker-service"),
    KAFKA_CONSUMER_GROUP: z.string().min(1).default("worker-executors"),
    KAFKA_REPLICATION_FACTOR: z.coerce.number().int().positive().max(3).default(1),
    KAFKA_AUTO_CREATE_TOPICS: envBool(true),
    KAFKA_SSL: envBool(false),
    KAFKA_SASL_MECHANISM: z.string().optional(),
    KAFKA_USERNAME: z.string().optional(),
    KAFKA_PASSWORD: z.string().optional(),
    LOG_LEVEL: z
      .enum(["fatal", "error", "warn", "info", "debug", "trace", "silent"])
      .default("info"),
    LOCAL_TASK_FAILURE_RATE: z.coerce.number().min(0).max(1).default(0),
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

export type WorkerEnv = z.infer<typeof envSchema>;

export function loadEnv(): WorkerEnv {
  const parsed = envSchema.safeParse(process.env);
  if (!parsed.success) {
    console.error("Invalid environment:", parsed.error.flatten().fieldErrors);
    console.error(parsed.error.issues.map((i) => `${i.path.join(".")}: ${i.message}`).join("\n"));
    process.exit(1);
  }
  return parsed.data;
}
