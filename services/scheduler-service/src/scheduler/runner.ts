import type { WorkflowSchedule } from "@prisma/client";
import type { KafkaLogger } from "@orchestrator/shared";
import { SCHEDULE_ACTIVE } from "../constants/schedule-status.js";
import type { SchedulerEnv } from "../config/env.js";
import type { SchedulerLogger } from "../logger.js";
import { prisma } from "../lib/prisma.js";
import { dispatchWorkflowFromSchedule } from "../lib/workflow-dispatch.js";
import { getOrchestratorProducer } from "../kafka/producer.js";
import { computeLatestDueFire } from "./cron-due.js";

export type SchedulerLoopHandle = {
  stop(): void;
};

function kafkaLoggerAdapter(log: SchedulerLogger): KafkaLogger {
  return {
    info: (o, m?) => log.info(o, m),
    warn: (o, m?) => log.warn(o, m),
    error: (o, m?) => log.error(o, m),
    debug: (o, m?) => log.debug(o, m),
  };
}

export function startSchedulerLoop(
  env: SchedulerEnv,
  log: SchedulerLogger,
): SchedulerLoopHandle {
  const kafkaLog = kafkaLoggerAdapter(log);
  let stopped = false;
  let timer: ReturnType<typeof setInterval> | undefined;

  const tick = (): void => {
    void evaluateSchedules(log, kafkaLog).catch((err: unknown) => {
      log.error({ evt: "scheduler.tick.failed", topic: "scheduler", err }, "scheduler tick failed");
    });
  };

  timer = setInterval(tick, env.SCHEDULER_TICK_INTERVAL_MS);

  tick();

  log.info(
    {
      evt: "scheduler.loop.start",
      topic: "scheduler",
      SCHEDULER_TICK_INTERVAL_MS: env.SCHEDULER_TICK_INTERVAL_MS,
    },
    "cron scheduler loop started",
  );

  return {
    stop() {
      if (stopped) return;
      stopped = true;
      if (timer !== undefined) clearInterval(timer);
      log.info({ evt: "scheduler.loop.stop", topic: "scheduler" }, "cron scheduler loop stopped");
    },
  };
}

async function evaluateSchedules(log: SchedulerLogger, kafkaLog: KafkaLogger): Promise<void> {
  const schedules = await prisma.workflowSchedule.findMany({
    where: { status: SCHEDULE_ACTIVE },
  });

  log.debug(
    { evt: "scheduler.tick.poll", topic: "scheduler", scheduleCount: schedules.length },
    "evaluating cron schedules",
  );

  const now = new Date();
  for (const schedule of schedules) {
    await maybeFireSchedule(schedule, now, log, kafkaLog);
  }
}

async function maybeFireSchedule(
  schedule: WorkflowSchedule,
  now: Date,
  log: SchedulerLogger,
  kafkaLog: KafkaLogger,
): Promise<void> {
  const anchor = schedule.lastTriggeredAt ?? schedule.createdAt;
  let due: ReturnType<typeof computeLatestDueFire>;
  try {
    due = computeLatestDueFire({
      cronExpression: schedule.cronExpression,
      timeZone: schedule.timeZone,
      anchor,
      now,
    });
  } catch (err) {
    log.error(
      {
        evt: "scheduler.cron.eval_failed",
        topic: "scheduler",
        scheduleId: schedule.id,
        workflowId: schedule.workflowId,
        cronExpression: schedule.cronExpression,
        timeZone: schedule.timeZone,
        err,
      },
      "cron evaluation failed — fix expression or TZ; skipping tick",
    );
    return;
  }

  if (!due) {
    log.debug(
      {
        evt: "scheduler.tick.not_due",
        topic: "scheduler",
        scheduleId: schedule.id,
        workflowId: schedule.workflowId,
      },
      "no due cron occurrence",
    );
    return;
  }

  const { fireTime, missedTicks } = due;

  if (missedTicks > 1) {
    log.warn(
      {
        evt: "scheduler.run.catch_up",
        topic: "scheduler",
        scheduleId: schedule.id,
        workflowId: schedule.workflowId,
        fireTimeIso: fireTime.toISOString(),
        missedTicks,
        note: "consolidating missed ticks into a single workflow run",
      },
      "missed cron ticks consolidated",
    );
  }

  log.info(
    {
      evt: "scheduler.run.due",
      topic: "scheduler",
      scheduleId: schedule.id,
      workflowId: schedule.workflowId,
      ownerId: schedule.ownerId,
      fireTimeIso: fireTime.toISOString(),
      missedTicks,
    },
    "cron fire — dispatching workflow",
  );

  const producer = getOrchestratorProducer();

  try {
    const result = await dispatchWorkflowFromSchedule({
      prisma,
      producer,
      workflowId: schedule.workflowId,
      ownerId: schedule.ownerId,
      scheduleId: schedule.id,
      kafkaLog,
      log: {
        info: (o, m?) => log.info(o, m),
        warn: (o, m?) => log.warn(o, m),
        error: (o, m?) => log.error(o, m),
      },
    });

    await prisma.workflowSchedule.update({
      where: { id: schedule.id },
      data: { lastTriggeredAt: fireTime },
    });

    log.info(
      {
        evt: "scheduler.run.completed",
        topic: "scheduler",
        scheduleId: schedule.id,
        workflowId: schedule.workflowId,
        workflowExecutionId: result.workflowExecutionId,
        fireTimeIso: fireTime.toISOString(),
      },
      "scheduled workflow dispatched",
    );
  } catch (err) {
    const code = typeof err === "object" && err !== null && "code" in err ? String(err.code) : undefined;
    log.error(
      {
        evt: "scheduler.run.failed",
        topic: "scheduler",
        scheduleId: schedule.id,
        workflowId: schedule.workflowId,
        fireTimeIso: fireTime.toISOString(),
        err,
        code,
      },
      "scheduled dispatch failed; leaving lastTriggeredAt unchanged for retry",
    );
    // Postgres idempotency / execution rows remain authoritative; cron will retry the same conceptual tick.
  }
}
