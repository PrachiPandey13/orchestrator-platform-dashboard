import cronParser from "cron-parser";
import { AppError } from "./http-error.js";

export function assertValidCronExpression(expression: string, timeZone: string): void {
  try {
    cronParser.parseExpression(expression, { currentDate: new Date(), tz: timeZone });
  } catch (err) {
    throw new AppError("Invalid cron expression or time zone", 400, "CRON_INVALID", err);
  }
}
