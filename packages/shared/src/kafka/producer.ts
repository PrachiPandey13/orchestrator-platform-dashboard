import { Kafka, logLevel } from "kafkajs";
import { obsFromOrchestratorPayload } from "../logging/observability.js";
import type { OrchestratorKafkaConnection } from "./connection.js";
import type { KafkaLogger } from "./logger.js";
import { SCHEMA_VERSION, nowIso } from "./events.js";

export type OrchestratorProducerOptions = {
  brokers: string[];
  clientId: string;
  logger: KafkaLogger;
  connection?: OrchestratorKafkaConnection;
};

export type ProduceJsonInput = {
  topic: string;
  /** Kafka partition key (e.g. workflowExecutionId) */
  key?: string;
  /** Event body including discriminant `type` */
  payload: Record<string, unknown> & { type: string };
};

export type OrchestratorProducer = {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  sendJson(input: ProduceJsonInput): Promise<void>;
};

/**
 * Idempotent Kafka producer with JSON payloads and structured produce logs.
 */
export function createOrchestratorProducer(
  options: OrchestratorProducerOptions,
): OrchestratorProducer {
  const kafka = new Kafka({
    brokers: options.brokers,
    clientId: options.clientId,
    logLevel: logLevel.NOTHING,
    ...(options.connection ?? {}),
  });

  const producer = kafka.producer({
    allowAutoTopicCreation: false,
    idempotent: true,
  });

  return {
    async connect() {
      await producer.connect();
      options.logger.info(
        { evt: "kafka.producer.connected", clientId: options.clientId },
        "kafka producer connected",
      );
    },

    async disconnect() {
      await producer.disconnect();
      options.logger.info({ evt: "kafka.producer.disconnected" }, "kafka producer disconnected");
    },

    async sendJson(input: ProduceJsonInput) {
      const envelope = {
        schemaVersion: SCHEMA_VERSION,
        occurredAt: nowIso(),
        ...input.payload,
      };
      options.logger.info(
        {
          evt: "kafka.produce",
          topic: input.topic,
          key: input.key,
          type: input.payload.type,
          ...obsFromOrchestratorPayload(input.payload as Record<string, unknown>, input.topic),
        },
        "kafka produce",
      );
      await producer.send({
        topic: input.topic,
        messages: [
          {
            key: input.key ?? null,
            value: JSON.stringify(envelope),
          },
        ],
      });
    },
  };
}
