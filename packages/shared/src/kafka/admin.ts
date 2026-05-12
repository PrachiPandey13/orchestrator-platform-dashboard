import { Kafka, logLevel } from "kafkajs";
import type { OrchestratorKafkaConnection } from "./connection.js";
import type { KafkaLogger } from "./logger.js";
import { ALL_KAFKA_TOPICS } from "./topics.js";

export type EnsureTopicsOptions = {
  brokers: string[];
  clientId: string;
  logger: KafkaLogger;
  /** Single-broker local clusters use 1 */
  replicationFactor?: number;
  /** TLS + SASL for managed Kafka (same shape as producer/consumer). */
  connection?: OrchestratorKafkaConnection;
};

/**
 * Idempotently creates orchestrator topics (no-op if they already exist).
 */
export async function ensureKafkaTopics(options: EnsureTopicsOptions): Promise<void> {
  const kafka = new Kafka({
    brokers: options.brokers,
    clientId: `${options.clientId}-admin`,
    logLevel: logLevel.NOTHING,
    ...(options.connection ?? {}),
  });
  const admin = kafka.admin();
  await admin.connect();
  try {
    const existing = await admin.listTopics();
    const missing = ALL_KAFKA_TOPICS.filter((t) => !existing.includes(t));
    if (missing.length === 0) {
      options.logger.info({ evt: "kafka.topics.ensure", status: "all_present" }, "kafka topics ok");
      return;
    }
    const rf = options.replicationFactor ?? 1;
    await admin.createTopics({
      topics: missing.map((topic) => ({
        topic,
        numPartitions: 1,
        replicationFactor: rf,
      })),
      waitForLeaders: true,
    });
    options.logger.info(
      { evt: "kafka.topics.created", topics: missing, replicationFactor: rf },
      "created missing kafka topics",
    );
  } finally {
    await admin.disconnect();
  }
}
