import { Redis } from "ioredis";

export type CreateRedisClientOptions = {
  /** e.g. redis://localhost:6379 */
  url: string;
  /** Called on connection errors (optional). */
  onError?: (err: Error) => void;
};

/**
 * Single shared-style Redis client. Call `quit()` on shutdown.
 */
export function createRedisClient(options: CreateRedisClientOptions): Redis {
  const client = new Redis(options.url, {
    maxRetriesPerRequest: 3,
    enableReadyCheck: true,
    lazyConnect: false,
  });
  if (options.onError) {
    client.on("error", options.onError);
  }
  return client;
}
