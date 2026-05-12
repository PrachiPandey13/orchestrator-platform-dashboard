import {
  buildKafkaJsConnectionSubset,
  createOrchestratorProducer,
  ensureKafkaTopics,
  type KafkaLogger,
  type OrchestratorProducer,
} from "@orchestrator/shared";
import type { SchedulerEnv } from "../config/env.js";

let producerSingleton: OrchestratorProducer | null = null;

export function parseBrokers(raw: string): string[] {
  return raw
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

export function getOrchestratorProducer(): OrchestratorProducer {
  if (!producerSingleton) throw new Error("Kafka producer not initialized");
  return producerSingleton;
}

export async function bootstrapKafkaProducer(
  env: SchedulerEnv,
  kafkaLogger: KafkaLogger,
): Promise<OrchestratorProducer> {
  const brokers = parseBrokers(env.KAFKA_BROKERS);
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
      logger: kafkaLogger,
      replicationFactor: env.KAFKA_REPLICATION_FACTOR,
      connection,
    });
  } else {
    kafkaLogger.info(
      { evt: "kafka.topics.ensure_skipped", reason: "KAFKA_AUTO_CREATE_TOPICS=false" },
      "skipping Kafka admin topic creation",
    );
  }

  producerSingleton = createOrchestratorProducer({
    brokers,
    clientId: env.KAFKA_CLIENT_ID,
    logger: kafkaLogger,
    connection,
  });
  await producerSingleton.connect();
  return producerSingleton;
}

export async function shutdownKafkaProducer(): Promise<void> {
  if (!producerSingleton) return;
  try {
    await producerSingleton.disconnect();
  } finally {
    producerSingleton = null;
  }
}
