import { describe, expect, it } from "vitest";
import { computeRetryBackoffMs, getTaskRetryPolicy } from "./retry-policy.js";

describe("getTaskRetryPolicy", () => {
  const dag = {
    tasks: [
      { taskId: "A", retry: 3 },
      {
        taskId: "B",
        retry: { maxAttempts: 5, strategy: "exponential" as const, delayMs: 100 },
      },
      { taskId: "C" },
    ],
  };

  it("treats numeric retry as maxAttempts", () => {
    expect(getTaskRetryPolicy(dag, "A")).toEqual({
      maxAttempts: 3,
      strategy: "fixed",
      delayMs: 500,
    });
  });

  it("parses object config", () => {
    expect(getTaskRetryPolicy(dag, "B").maxAttempts).toBe(5);
    expect(getTaskRetryPolicy(dag, "B").strategy).toBe("exponential");
    expect(getTaskRetryPolicy(dag, "B").delayMs).toBe(100);
  });

  it("defaults missing task to single attempt", () => {
    expect(getTaskRetryPolicy(dag, "C").maxAttempts).toBe(1);
  });
});

describe("computeRetryBackoffMs", () => {
  const fixed = { maxAttempts: 3, strategy: "fixed" as const, delayMs: 200 };
  const exp = { maxAttempts: 3, strategy: "exponential" as const, delayMs: 100 };

  it("fixed strategy ignores failure index", () => {
    expect(computeRetryBackoffMs(fixed, 1)).toBe(200);
    expect(computeRetryBackoffMs(fixed, 2)).toBe(200);
  });

  it("exponential grows with newRetryCount", () => {
    expect(computeRetryBackoffMs(exp, 1)).toBe(100);
    expect(computeRetryBackoffMs(exp, 2)).toBe(200);
    expect(computeRetryBackoffMs(exp, 3)).toBe(400);
  });
});
