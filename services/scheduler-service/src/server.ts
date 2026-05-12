import { loadEnv } from "./config/env.js";
import { bootstrapKafkaProducer, shutdownKafkaProducer } from "./kafka/producer.js";
import type { KafkaLogger } from "@orchestrator/shared";
import { createLogger } from "./logger.js";
import { prisma } from "./lib/prisma.js";
import { buildApp } from "./app.js";
import { startSchedulerLoop } from "./scheduler/runner.js";

function kafkaLoggerAdapter(log: ReturnType<typeof createLogger>): KafkaLogger {
  return {
    info: (o, m?) => log.info(o, m),
    warn: (o, m?) => log.warn(o, m),
    error: (o, m?) => log.error(o, m),
    debug: (o, m?) => log.debug(o, m),
  };
}

const env = loadEnv();
const log = createLogger(env);
log.info({ evt: "scheduler.bootstrap" }, "scheduler-service booting");

const kafkaAdapter = kafkaLoggerAdapter(log.child({ subsystem: "kafka" }));
await bootstrapKafkaProducer(env, kafkaAdapter);

const schedulerHandle = startSchedulerLoop(env, log.child({ subsystem: "cron" }));

const app = await buildApp(env);

app.addHook("onClose", async () => {
  schedulerHandle.stop();
  await shutdownKafkaProducer();
  await prisma.$disconnect();
});

async function shutdown(): Promise<void> {
  try {
    await app.close();
    process.exit(0);
  } catch (err) {
    log.error({ evt: "scheduler.shutdown.error", err }, "shutdown failed");
    process.exit(1);
  }
}

let shuttingDown = false;

for (const signal of ["SIGINT", "SIGTERM"] as const) {
  process.once(signal, () => {
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;
    log.info({ evt: "scheduler.signal", signal }, "received shutdown signal");
    void shutdown();
  });
}

try {
  await app.listen({ port: env.PORT, host: env.HOST });
  log.info({ evt: "http.listen", host: env.HOST, port: env.PORT }, "listening for schedule API");
} catch (err) {
  log.error({ evt: "http.listen.error", err }, "failed to listen");
  schedulerHandle.stop();
  await shutdownKafkaProducer();
  await prisma.$disconnect();
  process.exit(1);
}
