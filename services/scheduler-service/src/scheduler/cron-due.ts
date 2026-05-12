import cronParser from "cron-parser";

const MAX_SKIP_ITERATIONS = 5000;

export class CronEvaluationError extends Error {
  readonly causeUnknown?: unknown;
  constructor(message: string, options?: { cause?: unknown }) {
    super(message);
    this.name = "CronEvaluationError";
    this.causeUnknown = options?.cause;
  }
}

/**
 * Walks cron ticks after `anchor` (`lastTriggeredAt` or schedule `createdAt`) and returns the
 * latest cron instant that is still <= `now`, consolidating multiple dropped ticks into one logical fire.
 */
export function computeLatestDueFire(params: {
  cronExpression: string;
  timeZone: string;
  anchor: Date;
  now: Date;
}): { fireTime: Date; missedTicks: number } | null {
  const tz = params.timeZone || "UTC";
  let anchor = params.anchor;
  let missedTicks = 0;
  let latestPast: Date | null = null;

  for (let i = 0; i < MAX_SKIP_ITERATIONS; i++) {
    let nextFire: Date;
    try {
      nextFire = cronParser.parseExpression(params.cronExpression, {
        currentDate: anchor,
        tz,
      })
        .next()
        .toDate();
    } catch (cause) {
      throw new CronEvaluationError(
        `invalid cron expression or time zone (${tz})`,
        { cause },
      );
    }

    if (nextFire > params.now) break;
    latestPast = nextFire;
    missedTicks += 1;
    anchor = nextFire;
  }

  if (!latestPast) return null;

  return { fireTime: latestPast, missedTicks };
}
