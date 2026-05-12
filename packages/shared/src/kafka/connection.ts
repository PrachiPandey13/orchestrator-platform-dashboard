import type { KafkaConfig } from "kafkajs";

/**
 * Subset of KafkaJS `Kafka` constructor options used for managed clusters (TLS + SASL).
 * @see https://kafka.js.org/docs/configuration
 */
export type OrchestratorKafkaConnection = Pick<KafkaConfig, "ssl" | "sasl">;

export type BuildKafkaConnectionInput = {
  ssl: boolean;
  saslMechanism?: string;
  username?: string;
  password?: string;
};

/**
 * Builds `ssl` / `sasl` options for KafkaJS from environment-style fields.
 * - Local dev: omit SASL, `ssl: false` → empty object (plain TCP to Redpanda in Docker).
 * - Managed (Confluent / Redpanda Cloud): set `KAFKA_SSL=true` and SASL credentials.
 */
export function buildKafkaJsConnectionSubset(input: BuildKafkaConnectionInput): OrchestratorKafkaConnection {
  const out: OrchestratorKafkaConnection = {};
  if (input.ssl) {
    out.ssl = true;
  }

  const mechanismRaw = input.saslMechanism?.trim();
  if (!mechanismRaw) {
    if (input.username?.trim() || (input.password !== undefined && input.password !== "")) {
      throw new Error("KAFKA_USERNAME / KAFKA_PASSWORD require KAFKA_SASL_MECHANISM to be set");
    }
    return out;
  }

  if (!input.ssl) {
    throw new Error("KAFKA_SSL=true is required when KAFKA_SASL_MECHANISM is set (managed Kafka uses TLS)");
  }

  const username = input.username?.trim() ?? "";
  const password = input.password ?? "";
  if (!username || password === "") {
    throw new Error("KAFKA_USERNAME and KAFKA_PASSWORD are required when KAFKA_SASL_MECHANISM is set");
  }

  const m = mechanismRaw.toLowerCase();
  if (m === "plain") {
    out.sasl = { mechanism: "plain", username, password };
    return out;
  }
  if (m === "scram-sha-256" || m === "scram-256") {
    out.sasl = { mechanism: "scram-sha-256", username, password };
    return out;
  }
  if (m === "scram-sha-512" || m === "scram-512") {
    out.sasl = { mechanism: "scram-sha-512", username, password };
    return out;
  }

  throw new Error(
    `Unsupported KAFKA_SASL_MECHANISM "${mechanismRaw}". Use plain, scram-sha-256, or scram-sha-512 (Confluent / Redpanda Cloud).`,
  );
}
