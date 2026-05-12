import { describe, expect, it } from "vitest";
import { validateAndPlanDag } from "./validate-and-plan.js";

const validPipelineDag = {
  name: "daily-data-pipeline",
  tasks: [
    { taskId: "fetch-data", type: "http", retry: 3 },
    { taskId: "transform-data", dependsOn: ["fetch-data"] },
    { taskId: "store-data", dependsOn: ["transform-data"] },
  ],
};

describe("validateAndPlanDag", () => {
  it("accepts a valid DAG and returns topo order, parallel batches, and graph", () => {
    const result = validateAndPlanDag(validPipelineDag);
    expect(result.ok).toBe(true);
    if (!result.ok) return;

    expect(result.plan.topologicalOrder).toEqual([
      "fetch-data",
      "transform-data",
      "store-data",
    ]);

    expect(result.plan.parallelBatches).toEqual([
      ["fetch-data"],
      ["transform-data"],
      ["store-data"],
    ]);

    const { dependencyGraph } = result.plan;
    expect(dependencyGraph.nodes.sort()).toEqual([
      "fetch-data",
      "store-data",
      "transform-data",
    ]);
    expect(dependencyGraph.predecessors["fetch-data"]).toEqual([]);
    expect(dependencyGraph.predecessors["transform-data"]).toEqual(["fetch-data"]);
    expect(dependencyGraph.predecessors["store-data"]).toEqual(["transform-data"]);
    expect(dependencyGraph.successors["fetch-data"]).toEqual(["transform-data"]);
    expect(dependencyGraph.successors["transform-data"]).toEqual(["store-data"]);
    expect(dependencyGraph.successors["store-data"]).toEqual([]);
    expect(dependencyGraph.edges).toEqual([
      { from: "fetch-data", to: "transform-data" },
      { from: "transform-data", to: "store-data" },
    ]);
  });

  it("reports MISSING_DEPENDENCY when dependsOn references an unknown taskId", () => {
    const result = validateAndPlanDag({
      tasks: [
        { taskId: "a", dependsOn: ["ghost"] },
        { taskId: "b" },
      ],
    });
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.errors).toEqual([
      {
        code: "MISSING_DEPENDENCY",
        taskId: "a",
        missingDependency: "ghost",
      },
    ]);
  });

  it("reports DUPLICATE_TASK_ID when two tasks share the same taskId", () => {
    const result = validateAndPlanDag({
      tasks: [
        { taskId: "dup" },
        { taskId: "dup", dependsOn: [] },
        { taskId: "unique" },
      ],
    });
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.errors).toEqual([{ code: "DUPLICATE_TASK_ID", taskId: "dup" }]);
  });

  it("detects a cycle via DFS and returns CYCLE", () => {
    const result = validateAndPlanDag({
      tasks: [
        { taskId: "a", dependsOn: ["c"] },
        { taskId: "b", dependsOn: ["a"] },
        { taskId: "c", dependsOn: ["b"] },
      ],
    });
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.errors).toHaveLength(1);
    const err = result.errors[0];
    expect(err.code).toBe("CYCLE");
    if (err.code !== "CYCLE") return;
    expect(err.cycle.length).toBeGreaterThanOrEqual(2);
    expect(new Set(err.cycle).size).toBeLessThan(err.cycle.length);
  });

  it("groups independent roots into one parallel batch", () => {
    const result = validateAndPlanDag({
      tasks: [
        { taskId: "z-root" },
        { taskId: "a-root" },
        { taskId: "join", dependsOn: ["z-root", "a-root"] },
      ],
    });
    expect(result.ok).toBe(true);
    if (!result.ok) return;
    expect(result.plan.parallelBatches[0]).toEqual(["a-root", "z-root"]);
    expect(result.plan.topologicalOrder).toEqual(["a-root", "z-root", "join"]);
  });
});
