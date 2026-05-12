import { randomUUID } from "node:crypto";
import { hostname } from "node:os";
import { pid } from "node:process";
import {
  acquireTaskLock,
  buildKafkaJsConnectionSubset,
  createOrchestratorConsumer,
  createOrchestratorProducer,
  createRedisClient,
  ensureKafkaTopics,
  KAFKA_TOPICS,
  obs,
  releaseTaskLock,
  removeWorkerHeartbeat,
  safeParseEventByTopic,
  setWorkerHeartbeat,
  startTimer,
  type ConsumerMessageContext,
  type OrchestratorProducer,
  type WorkerHeartbeatStatus,
} from "@orchestrator/shared";
import { loadEnv } from "./config/env.js";
import { createWorkerLogger } from "./logger.js";
import { startHealthHttpServer } from "./health-server.js";

function parseBrokers(raw: string): string[] {
  return raw
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

function maskRedisUrl(url: string): string {
  return url.replace(/:([^:@/]+)@/, ":****@");
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

function randomDelayMs(): number {
  return 200 + Math.floor(Math.random() * 900);
}

const env = loadEnv();
const log = createWorkerLogger(env);
const WORKER_ID = `worker:${hostname()}:${pid}`;
const hostLabel = hostname();

const kafkaBrokersList = parseBrokers(env.KAFKA_BROKERS);
log.info(
  {
    ...obs({ evt: "worker.bootstrap.config", topic: "bootstrap" }),
    kafkaBrokers: kafkaBrokersList,
    kafkaBrokersRaw: env.KAFKA_BROKERS.trim(),
    redisUrl: maskRedisUrl(env.REDIS_URL),
    healthListen: `${env.HEALTH_HOST}:${env.HEALTH_PORT}`,
  },
  "worker-service effective env: Kafka broker list, Redis URL (password masked if present), health bind",
);

let activeTasks = 0;

const redis = createRedisClient({
  url: env.REDIS_URL,
  onError: (err) => {
    log.error(
      { ...obs({ evt: "redis.error", topic: "redis" }), err: String(err) },
      "redis client error",
    );
  },
});
await redis.ping();

let kafkaConsumerConnected = false;

const healthControls = startHealthHttpServer({
  env,
  redis,
  isConsumerConnected: () => kafkaConsumerConnected,
  logWarn: (msg, err) =>
    log.warn(
      {
        ...obs({ evt: "worker.health.error", topic: "http" }),
        err: err !== undefined ? String(err) : undefined,
      },
      msg,
    ),
  onListening: () =>
    log.info(
      {
        ...obs({ evt: "worker.health.listen", topic: "http" }),
        host: env.HEALTH_HOST,
        port: env.HEALTH_PORT,
      },
      "health server listening (/health, /health/ready)",
    ),
});

async function writeHeartbeat(status: WorkerHeartbeatStatus): Promise<void> {
  await setWorkerHeartbeat(
    redis,
    {
      workerId: WORKER_ID,
      timestamp: new Date().toISOString(),
      activeTasks,
      status,
      hostname: hostLabel,
    },
    env.HEARTBEAT_TTL_SECONDS,
  );
}

const heartbeatTimer = setInterval(() => {
  void writeHeartbeat("RUNNING").catch((err) => {
    log.error(
      { ...obs({ evt: "worker.heartbeat.error", workerId: WORKER_ID }), err: String(err) },
      "heartbeat failed",
    );
  });
}, env.HEARTBEAT_INTERVAL_MS);

async function handleTaskQueued(ctx: ConsumerMessageContext, producer: OrchestratorProducer): Promise<void> {
  const ctxObs = obs({
    evt: "worker.consume.task_queued",
    topic: ctx.topic,
    partition: ctx.partition,
    offset: ctx.offset,
    workerId: WORKER_ID,
  });

  const parsed = safeParseEventByTopic(ctx.topic, ctx.value);
  if (!parsed.ok) {
    log.error(
      { ...ctxObs, evt: "worker.task_queued.parse_error", err: String(parsed.error) },
      "invalid task.queued payload",
    );
    return;
  }
  const event = parsed.event;
  if (event.type !== "task.queued") return;

  const { workflowExecutionId, taskId, correlationId, workflowId } = event;
  const lockToken = randomUUID();

  const locked = await acquireTaskLock(
    redis,
    workflowExecutionId,
    taskId,
    lockToken,
    env.TASK_LOCK_TTL_SECONDS,
  );
  if (!locked) {
    log.info(
      obs({
        evt: "worker.task_lock.not_acquired",
        correlationId,
        workflowExecutionId,
        workflowId,
        taskId,
        workerId: WORKER_ID,
        topic: ctx.topic,
        partition: ctx.partition,
        offset: ctx.offset,
      }),
      "skipped duplicate task.queued — lock held by another execution",
    );
    return;
  }

  activeTasks += 1;
  const runTimer = startTimer();
  try {
    await producer.sendJson({
      topic: KAFKA_TOPICS.TASK_STARTED,
      key: workflowExecutionId,
      payload: {
        type: "task.started",
        correlationId,
        workflowExecutionId,
        workflowId,
        taskId,
        workerId: WORKER_ID,
      },
    });

    const delayMs = randomDelayMs();
    log.debug(
      {
        ...obs({
          evt: "worker.task.simulate",
          correlationId,
          workflowExecutionId,
          workflowId,
          taskId,
          workerId: WORKER_ID,
          topic: ctx.topic,
        }),
        delayMs,
      },
      "simulating task",
    );
    await sleep(delayMs);

    if (env.LOCAL_TASK_FAILURE_RATE > 0 && Math.random() < env.LOCAL_TASK_FAILURE_RATE) {
      await producer.sendJson({
        topic: KAFKA_TOPICS.TASK_FAILED,
        key: workflowExecutionId,
        payload: {
          type: "task.failed",
          correlationId,
          workflowExecutionId,
          workflowId,
          taskId,
          error: `simulated failure for ${taskId}`,
        },
      });
      log.warn(
        obs({
          evt: "worker.task.failed",
          correlationId,
          workflowExecutionId,
          workflowId,
          taskId,
          workerId: WORKER_ID,
          topic: KAFKA_TOPICS.TASK_FAILED,
          durationMs: runTimer(),
        }),
        "published task.failed",
      );
      return;
    }

    await producer.sendJson({
      topic: KAFKA_TOPICS.TASK_COMPLETED,
      key: workflowExecutionId,
      payload: {
        type: "task.completed",
        correlationId,
        workflowExecutionId,
        workflowId,
        taskId,
      },
    });
    log.info(
      obs({
        evt: "worker.task.completed",
        correlationId,
        workflowExecutionId,
        workflowId,
        taskId,
        workerId: WORKER_ID,
        topic: KAFKA_TOPICS.TASK_COMPLETED,
        durationMs: runTimer(),
      }),
      "published task.completed",
    );
  } finally {
    activeTasks -= 1;
    try {
      await releaseTaskLock(redis, workflowExecutionId, taskId, lockToken);
    } catch (err) {
      log.warn(
        obs({
          evt: "worker.task_lock.release_error",
          correlationId,
          workflowExecutionId,
          workflowId,
          taskId,
          workerId: WORKER_ID,
          topic: "redis",
        }),
        `failed to release task lock (TTL will expire): ${String(err)}`,
      );
    }
  }
}

const brokers = kafkaBrokersList;

const kafkaLogger = {
  info: (o: Record<string, unknown>, m?: string) => log.info(o, m),
  warn: (o: Record<string, unknown>, m?: string) => log.warn(o, m),
  error: (o: Record<string, unknown>, m?: string) => log.error(o, m),
  debug: (o: Record<string, unknown>, m?: string) => log.debug(o, m),
};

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
  log.info(
    { ...obs({ evt: "kafka.topics.ensure_skipped", topic: "bootstrap" }), reason: "KAFKA_AUTO_CREATE_TOPICS=false" },
    "skipping Kafka admin topic creation",
  );
}

const producer = createOrchestratorProducer({
  brokers,
  clientId: env.KAFKA_CLIENT_ID,
  logger: kafkaLogger,
  connection,
});
await producer.connect();

const consumer = createOrchestratorConsumer({
  brokers,
  clientId: `${env.KAFKA_CLIENT_ID}-task-consumer`,
  groupId: env.KAFKA_CONSUMER_GROUP,
  topics: [KAFKA_TOPICS.TASK_QUEUED],
  logger: kafkaLogger,
  connection,
  eachMessage: async (ctx) => {
    await handleTaskQueued(ctx, producer);
    await ctx.heartbeat();
  },
});

await consumer.connect();
kafkaConsumerConnected = true;
healthControls.setDependenciesReady(true);
void consumer.run();

await writeHeartbeat("RUNNING").catch((err) => {
  log.error(
    { ...obs({ evt: "worker.heartbeat.initial_error", workerId: WORKER_ID }), err: String(err) },
    "initial heartbeat failed",
  );
});

log.info(
  {
    ...obs({
      evt: "worker.ready",
      workerId: WORKER_ID,
      topic: KAFKA_TOPICS.TASK_QUEUED,
    }),
    brokers,
    redis: maskRedisUrl(env.REDIS_URL),
  },
  "worker-service consuming task.queued",
);

async function shutdown(signal: string) {
  log.info(obs({ evt: "worker.shutdown", workerId: WORKER_ID }), `shutting down (${signal})`);
  kafkaConsumerConnected = false;
  healthControls.setDependenciesReady(false);
  clearInterval(heartbeatTimer);
  try {
    await healthControls.close();
  } catch (err) {
    log.warn(
      { ...obs({ evt: "worker.health.shutdown_error", workerId: WORKER_ID }), err: String(err) },
      "health server close issue",
    );
  }
  try {
    await writeHeartbeat("STOPPING");
  } catch (err) {
    log.warn(
      { ...obs({ evt: "worker.heartbeat.stopping_error", workerId: WORKER_ID }), err: String(err) },
      "failed to write STOPPING heartbeat",
    );
  }
  try {
    await consumer.stop();
    await consumer.disconnect();
  } catch (err) {
    log.warn(
      { ...obs({ evt: "worker.kafka.consumer_shutdown_error", workerId: WORKER_ID }), err: String(err) },
      "consumer shutdown issue",
    );
  }
  try {
    await producer.disconnect();
  } catch (err) {
    log.warn(
      { ...obs({ evt: "worker.kafka.producer_shutdown_error", workerId: WORKER_ID }), err: String(err) },
      "producer shutdown issue",
    );
  }
  try {
    await removeWorkerHeartbeat(redis, WORKER_ID);
  } catch (err) {
    log.warn(
      { ...obs({ evt: "worker.redis.remove_heartbeat_error", workerId: WORKER_ID }), err: String(err) },
      "failed to remove heartbeat",
    );
  }
  try {
    await redis.quit();
  } catch (err) {
    log.warn(
      { ...obs({ evt: "worker.redis.quit_error", workerId: WORKER_ID }), err: String(err) },
      "redis quit issue",
    );
  }
  process.exit(0);
}

let shuttingDown = false;

function requestShutdown(signal: string) {
  if (shuttingDown) {
    return;
  }
  shuttingDown = true;
  void shutdown(signal);
}

process.on("SIGINT", () => requestShutdown("SIGINT"));
process.on("SIGTERM", () => requestShutdown("SIGTERM"));
