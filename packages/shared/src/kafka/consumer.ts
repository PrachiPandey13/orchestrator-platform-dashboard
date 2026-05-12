import { Kafka, logLevel } from "kafkajs";
import type { Consumer, EachBatchPayload, KafkaMessage } from "kafkajs";
import { obs } from "../logging/observability.js";
import type { OrchestratorKafkaConnection } from "./connection.js";
import type { KafkaLogger } from "./logger.js";

export type ConsumerMessageContext = {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  value: string;
  heartbeat: () => Promise<void>;
};

export type OrchestratorConsumerOptions = {
  brokers: string[];
  clientId: string;
  groupId: string;
  topics: readonly string[];
  fromBeginning?: boolean;
  logger: KafkaLogger;
  connection?: OrchestratorKafkaConnection;
  /** Process a single message; throw to retry (bounded) then skip offset. */
  eachMessage: (ctx: ConsumerMessageContext) => Promise<void>;
  maxRetriesPerMessage?: number;
  initialRetryDelayMs?: number;
};

export type OrchestratorConsumer = {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  /** Starts the consumption loop (does not await completion). */
  run(): void;
  stop(): Promise<void>;
};

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function processWithRetries(
  message: KafkaMessage,
  payload: EachBatchPayload,
  eachMessage: OrchestratorConsumerOptions["eachMessage"],
  logger: KafkaLogger,
  maxRetries: number,
  initialDelay: number,
): Promise<void> {
  const value = message.value?.toString() ?? "";
  const key = message.key?.toString() ?? null;
  const ctx: ConsumerMessageContext = {
    topic: payload.batch.topic,
    partition: payload.batch.partition,
    offset: message.offset,
    key,
    value,
    heartbeat: payload.heartbeat,
  };

  let lastErr: unknown;
  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    try {
      await eachMessage(ctx);
      return;
    } catch (err) {
      lastErr = err;
      logger.warn(
        {
          ...obs({
            evt: "kafka.consume.retry",
            topic: ctx.topic,
            partition: ctx.partition,
            offset: ctx.offset,
          }),
          attempt,
          maxRetries,
          err,
        },
        "message handler failed; retrying",
      );
      if (attempt < maxRetries) {
        const delay = initialDelay * 2 ** (attempt - 1);
        await sleep(delay);
        await payload.heartbeat();
      }
    }
  }
  logger.error(
    {
      ...obs({
        evt: "kafka.consume.poison",
        topic: ctx.topic,
        partition: ctx.partition,
        offset: ctx.offset,
      }),
      err: lastErr,
    },
    "message failed after retries; committing offset to unblock partition",
  );
}

/**
 * Consumer group runner with manual commits for at-least-once + bounded retries per message.
 */
export function createOrchestratorConsumer(
  options: OrchestratorConsumerOptions,
): OrchestratorConsumer {
  /** Default 1: no retry loop (DLQ/retry policy handled separately later). */
  const maxRetries = options.maxRetriesPerMessage ?? 1;
  const initialDelay = options.initialRetryDelayMs ?? 500;

  const kafka = new Kafka({
    brokers: options.brokers,
    clientId: options.clientId,
    logLevel: logLevel.NOTHING,
    ...(options.connection ?? {}),
  });

  const consumer: Consumer = kafka.consumer({
    groupId: options.groupId,
    sessionTimeout: 60000,
    rebalanceTimeout: 60000,
  });

  return {
    async connect() {
      await consumer.connect();
      for (const topic of options.topics) {
        await consumer.subscribe({
          topic,
          fromBeginning: options.fromBeginning ?? false,
        });
      }
      options.logger.info(
        {
          evt: "kafka.consumer.connected",
          clientId: options.clientId,
          groupId: options.groupId,
          topics: [...options.topics],
        },
        "kafka consumer connected",
      );
    },

    async disconnect() {
      await consumer.disconnect();
      options.logger.info({ evt: "kafka.consumer.disconnected" }, "kafka consumer disconnected");
    },

    run() {
      void consumer
        .run({
          eachBatchAutoResolve: false,
          eachBatch: async (payload) => {
            for (const message of payload.batch.messages) {
              options.logger.info(
                {
                  evt: "kafka.consume",
                  topic: payload.batch.topic,
                  partition: payload.batch.partition,
                  offset: message.offset,
                  key: message.key?.toString() ?? null,
                },
                "kafka consume message",
              );
              await processWithRetries(
                message,
                payload,
                options.eachMessage,
                options.logger,
                maxRetries,
                initialDelay,
              );
              payload.resolveOffset(message.offset);
              await payload.heartbeat();
              await payload.commitOffsetsIfNecessary();
            }
          },
        })
        .catch((err) => {
          options.logger.error({ evt: "kafka.consumer.run.error", err }, "kafka consumer crashed");
        });
    },

    async stop() {
      try {
        await consumer.stop();
      } catch {
        // ignore
      }
    },
  };
}
