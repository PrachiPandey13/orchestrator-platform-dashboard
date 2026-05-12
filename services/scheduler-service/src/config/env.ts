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
    PORT: z.coerce.number().int().positive().default(3001),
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
    KAFKA_CLIENT_ID: z.string().min(1).default("scheduler-service"),
    KAFKA_REPLICATION_FACTOR: z.coerce.number().int().positive().max(3).default(1),
    KAFKA_AUTO_CREATE_TOPICS: envBool(true),
    KAFKA_SSL: envBool(false),
    KAFKA_SASL_MECHANISM: z.string().optional(),
    KAFKA_USERNAME: z.string().optional(),
    KAFKA_PASSWORD: z.string().optional(),
    SCHEDULER_TICK_INTERVAL_MS: z.coerce.number().int().positive().default(10_000),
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

export type SchedulerEnv = z.infer<typeof envSchema>;

export function loadEnv(): SchedulerEnv {
  const parsed = envSchema.safeParse(process.env);
  if (!parsed.success) {
    console.error("Invalid environment variables:", parsed.error.flatten().fieldErrors);
    console.error(parsed.error.issues.map((i) => `${i.path.join(".")}: ${i.message}`).join("\n"));
    process.exit(1);
  }
  return parsed.data;
}
