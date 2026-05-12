import type { FastifyInstance } from "fastify";
import type { Env } from "../config/env.js";
import {
  buildKafkaJsConnectionSubset,
  createOrchestratorConsumer,
  createOrchestratorProducer,
  ensureKafkaTopics,
  KAFKA_TOPICS,
  type OrchestratorConsumer,
  type OrchestratorProducer,
} from "@orchestrator/shared";
import { handleExecutionKafkaMessage } from "../services/execution-kafka-handlers.service.js";

function parseBrokers(raw: string): string[] {
  return raw
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

let producerSingleton: OrchestratorProducer | null = null;

export function getOrchestratorProducer(): OrchestratorProducer {
  if (!producerSingleton) {
    throw new Error("Kafka producer is not initialized");
  }
  return producerSingleton;
}

export async function startKafkaLifecycle(app: FastifyInstance, env: Env): Promise<void> {
  const brokers = parseBrokers(env.KAFKA_BROKERS);
  const logger = app.log;
  const connection = buildKafkaJsConnectionSubset({
    ssl: env.KAFKA_SSL,
    saslMechanism: env.KAFKA_SASL_MECHANISM,
    username: env.KAFKA_USERNAME,
    password: env.KAFKA_PASSWORD,
  });

  if (env.KAFKA_AUTO_CREATE_TOPICS) {
    await ensureKafkaTopics({
      brokers,
      clientId: env.KAFKA_CLIENT_ID,
      logger: {
        info: (o, m) => logger.info(o, m),
        warn: (o, m) => logger.warn(o, m),
        error: (o, m) => logger.error(o, m),
        debug: (o, m) => logger.debug(o, m),
      },
      replicationFactor: env.KAFKA_REPLICATION_FACTOR,
      connection,
    });
  } else {
    logger.info(
      { evt: "kafka.topics.ensure_skipped", reason: "KAFKA_AUTO_CREATE_TOPICS=false" },
      "skipping Kafka admin topic creation (use pre-provisioned topics on managed clusters)",
    );
  }

  const producer = createOrchestratorProducer({
    brokers,
    clientId: env.KAFKA_CLIENT_ID,
    logger: {
      info: (o, m) => logger.info(o, m),
      warn: (o, m) => logger.warn(o, m),
      error: (o, m) => logger.error(o, m),
      debug: (o, m) => logger.debug(o, m),
    },
    connection,
  });
  await producer.connect();
  producerSingleton = producer;

  const consumer: OrchestratorConsumer = createOrchestratorConsumer({
    brokers,
    clientId: `${env.KAFKA_CLIENT_ID}-consumer`,
    groupId: env.KAFKA_CONSUMER_GROUP,
    topics: [
      KAFKA_TOPICS.TASK_STARTED,
      KAFKA_TOPICS.TASK_COMPLETED,
      KAFKA_TOPICS.TASK_FAILED,
    ],
    logger: {
      info: (o, m) => logger.info(o, m),
      warn: (o, m) => logger.warn(o, m),
      error: (o, m) => logger.error(o, m),
      debug: (o, m) => logger.debug(o, m),
    },
    eachMessage: async (ctx) => {
      await handleExecutionKafkaMessage(ctx, { producer, log: logger });
    },
    connection,
  });

  await consumer.connect();
  consumer.run();

  app.addHook("onClose", async () => {
    logger.info({ evt: "kafka.lifecycle.shutdown" }, "stopping kafka consumer and producer");
    await consumer.stop();
    await consumer.disconnect();
    await producer.disconnect();
    producerSingleton = null;
  });

  logger.info({ evt: "kafka.lifecycle.ready", brokers }, "kafka orchestration ready");
}
