/**
 * Blocks until infra TCP ports respond (PostgreSQL, Redis, Redpanda external listener).
 * Used by `npm run dev:all`. Override hosts/ports via environment variables below.
 */

import net from "node:net";
import { setTimeout as delay } from "node:timers/promises";

const timeoutMs = Number(process.env.WAIT_INFRA_TIMEOUT_MS ?? 120_000);

const probes = [
  {
    label: "Postgres",
    host: process.env.WAIT_PG_HOST ?? "127.0.0.1",
    port: Number(process.env.WAIT_PG_PORT ?? 55433),
  },
  {
    label: "Redis",
    host: process.env.WAIT_REDIS_HOST ?? "127.0.0.1",
    port: Number(process.env.WAIT_REDIS_PORT ?? 6379),
  },
  {
    label: "Kafka (Redpanda external)",
    host: process.env.WAIT_KAFKA_HOST ?? "127.0.0.1",
    port: Number(process.env.WAIT_KAFKA_PORT ?? 19092),
  },
];

function probePort(host, port) {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({ host, port, timeout: 5_000 }, () => {
      socket.destroy();
      resolve(undefined);
    });
    socket.on("error", reject);
  });
}

async function waitProbe({ label, host, port }) {
  const start = Date.now();
  process.stdout.write(`Waiting for ${label} at ${host}:${port}…\n`);
  while (Date.now() - start < timeoutMs) {
    try {
      await probePort(host, port);
      process.stdout.write(`${label} ready.\n`);
      return;
    } catch {
      await delay(1_000);
    }
  }
  throw new Error(`Timeout after ${timeoutMs}ms waiting for ${label} (${host}:${port})`);
}

await Promise.all(probes.map(waitProbe));
