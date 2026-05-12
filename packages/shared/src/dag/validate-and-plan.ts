import type {
  DagError,
  DagExecutionPlan,
  DagValidationResult,
  DependencyGraph,
} from "./types.js";

interface ParsedTask {
  taskId: string;
  dependsOn: string[];
}

function parseTasks(dagDefinition: unknown): { tasks: ParsedTask[] } | { errors: DagError[] } {
  const errors: DagError[] = [];

  if (dagDefinition === null || typeof dagDefinition !== "object" || Array.isArray(dagDefinition)) {
    return {
      errors: [
        {
          code: "INVALID_SHAPE",
          message: "dagDefinition must be a plain object",
        },
      ],
    };
  }

  const root = dagDefinition as Record<string, unknown>;
  const rawTasks = root.tasks;

  if (!Array.isArray(rawTasks)) {
    return {
      errors: [
        {
          code: "INVALID_SHAPE",
          message: "dagDefinition.tasks must be an array",
        },
      ],
    };
  }

  const tasks: ParsedTask[] = [];

  for (let i = 0; i < rawTasks.length; i++) {
    const item = rawTasks[i];
    if (item === null || typeof item !== "object" || Array.isArray(item)) {
      errors.push({
        code: "INVALID_SHAPE",
        message: `tasks[${i}] must be an object`,
      });
      continue;
    }

    const row = item as Record<string, unknown>;
    const taskId = row.taskId;

    if (typeof taskId !== "string" || taskId.trim().length === 0) {
      errors.push({
        code: "INVALID_SHAPE",
        message: `tasks[${i}].taskId must be a non-empty string`,
      });
      continue;
    }

    let dependsOn: string[] = [];
    if (row.dependsOn !== undefined) {
      if (!Array.isArray(row.dependsOn)) {
        errors.push({
          code: "INVALID_SHAPE",
          message: `tasks[${i}].dependsOn must be an array of strings when present`,
        });
        continue;
      }
      const deps: string[] = [];
      let depsOk = true;
      for (let j = 0; j < row.dependsOn.length; j++) {
        const d = row.dependsOn[j];
        if (typeof d !== "string" || d.trim().length === 0) {
          errors.push({
            code: "INVALID_SHAPE",
            message: `tasks[${i}].dependsOn[${j}] must be a non-empty string`,
          });
          depsOk = false;
          break;
        }
        deps.push(d);
      }
      if (!depsOk) {
        continue;
      }
      dependsOn = [...new Set(deps)];
    }

    const retryErr = validateRetryField(row, i);
    if (retryErr !== null) {
      errors.push(retryErr);
      continue;
    }

    tasks.push({ taskId, dependsOn });
  }

  if (errors.length) {
    return { errors };
  }

  return { tasks };
}

function validateRetryField(row: Record<string, unknown>, taskIndex: number): DagError | null {
  if (row.retry === undefined) return null;
  if (typeof row.retry === "number") {
    if (!Number.isInteger(row.retry) || row.retry < 1) {
      return {
        code: "INVALID_SHAPE",
        message: `tasks[${taskIndex}].retry must be a positive integer when numeric`,
      };
    }
    return null;
  }
  if (typeof row.retry === "object" && row.retry !== null && !Array.isArray(row.retry)) {
    const r = row.retry as Record<string, unknown>;
    if (
      r.maxAttempts !== undefined &&
      (typeof r.maxAttempts !== "number" ||
        !Number.isInteger(r.maxAttempts) ||
        r.maxAttempts < 1)
    ) {
      return {
        code: "INVALID_SHAPE",
        message: `tasks[${taskIndex}].retry.maxAttempts must be a positive integer`,
      };
    }
    if (
      r.delayMs !== undefined &&
      (typeof r.delayMs !== "number" || !Number.isFinite(r.delayMs) || r.delayMs < 0)
    ) {
      return {
        code: "INVALID_SHAPE",
        message: `tasks[${taskIndex}].retry.delayMs must be a non-negative number`,
      };
    }
    if (
      r.strategy !== undefined &&
      r.strategy !== "fixed" &&
      r.strategy !== "exponential"
    ) {
      return {
        code: "INVALID_SHAPE",
        message: `tasks[${taskIndex}].retry.strategy must be "fixed" or "exponential"`,
      };
    }
    return null;
  }
  return {
    code: "INVALID_SHAPE",
    message: `tasks[${taskIndex}].retry must be a number or object`,
  };
}

function findDuplicateTaskIds(tasks: ParsedTask[]): DagError[] {
  const seen = new Map<string, number>();
  for (const t of tasks) {
    seen.set(t.taskId, (seen.get(t.taskId) ?? 0) + 1);
  }
  const out: DagError[] = [];
  for (const [taskId, count] of seen) {
    if (count > 1) {
      out.push({ code: "DUPLICATE_TASK_ID", taskId });
    }
  }
  return out.sort((a, b) =>
    a.code === "DUPLICATE_TASK_ID" && b.code === "DUPLICATE_TASK_ID"
      ? a.taskId.localeCompare(b.taskId)
      : 0,
  );
}

function findMissingDependencies(
  tasks: ParsedTask[],
  idSet: Set<string>,
): DagError[] {
  const out: DagError[] = [];
  for (const t of tasks) {
    for (const dep of t.dependsOn) {
      if (!idSet.has(dep)) {
        out.push({
          code: "MISSING_DEPENDENCY",
          taskId: t.taskId,
          missingDependency: dep,
        });
      }
    }
  }
  return out.sort((a, b) => {
    if (a.code !== "MISSING_DEPENDENCY" || b.code !== "MISSING_DEPENDENCY") return 0;
    const c = a.taskId.localeCompare(b.taskId);
    return c !== 0 ? c : a.missingDependency.localeCompare(b.missingDependency);
  });
}

/** Builds adjacency: edge `dep -> task` when `task` lists `dep` in `dependsOn`. */
function buildAdjacency(tasks: ParsedTask[]): {
  adj: Map<string, string[]>;
  nodes: string[];
} {
  const nodes = tasks.map((t) => t.taskId);
  const adj = new Map<string, string[]>();
  for (const n of nodes) {
    adj.set(n, []);
  }
  for (const t of tasks) {
    for (const dep of t.dependsOn) {
      adj.get(dep)!.push(t.taskId);
    }
  }
  return { adj, nodes };
}

function buildPredecessors(tasks: ParsedTask[]): Map<string, string[]> {
  const preds = new Map<string, string[]>();
  for (const t of tasks) {
    preds.set(t.taskId, [...t.dependsOn]);
  }
  return preds;
}

/**
 * Cycle detection using depth-first search with three colors
 * (white = unvisited, gray = on stack, black = finished).
 */
function findCycleWithDfs(
  nodes: string[],
  adj: Map<string, string[]>,
): string[] | null {
  const color = new Map<string, "white" | "gray" | "black">();
  for (const n of nodes) {
    color.set(n, "white");
  }

  const stack: string[] = [];

  const dfs = (u: string): string[] | null => {
    color.set(u, "gray");
    stack.push(u);

    for (const v of adj.get(u) ?? []) {
      const c = color.get(v) ?? "white";
      if (c === "gray") {
        const idx = stack.indexOf(v);
        if (idx === -1) {
          return [v, u];
        }
        return stack.slice(idx).concat(v);
      }
      if (c === "white") {
        const cycle = dfs(v);
        if (cycle) return cycle;
      }
    }

    stack.pop();
    color.set(u, "black");
    return null;
  };

  for (const n of [...nodes].sort()) {
    if (color.get(n) === "white") {
      const cycle = dfs(n);
      if (cycle) return cycle;
    }
  }

  return null;
}

function buildDependencyGraph(
  tasks: ParsedTask[],
  preds: Map<string, string[]>,
  adj: Map<string, string[]>,
): DependencyGraph {
  const nodes = tasks.map((t) => t.taskId).sort();
  const edges: DependencyGraph["edges"] = [];
  for (const t of tasks) {
    for (const dep of t.dependsOn) {
      edges.push({ from: dep, to: t.taskId });
    }
  }
  edges.sort((a, b) =>
    a.from !== b.from ? a.from.localeCompare(b.from) : a.to.localeCompare(b.to),
  );

  const predecessors: Record<string, string[]> = {};
  const successors: Record<string, string[]> = {};
  for (const n of nodes) {
    predecessors[n] = [...(preds.get(n) ?? [])].sort();
    successors[n] = [...(adj.get(n) ?? [])].sort();
  }

  return { nodes, edges, predecessors, successors };
}

/**
 * Kahn-style layering: each batch is all tasks whose predecessors are already scheduled.
 * Deterministic: tasks and batches sorted lexicographically by taskId.
 */
function computeParallelBatches(
  nodes: string[],
  preds: Map<string, string[]>,
  succ: Map<string, string[]>,
): string[][] {
  const indegree = new Map<string, number>();
  for (const n of nodes) {
    indegree.set(n, preds.get(n)?.length ?? 0);
  }

  const batches: string[][] = [];
  const done = new Set<string>();

  let frontier = nodes
    .filter((n) => (indegree.get(n) ?? 0) === 0)
    .sort((a, b) => a.localeCompare(b));

  while (frontier.length > 0) {
    batches.push([...frontier]);
    const next: string[] = [];
    for (const u of frontier) {
      done.add(u);
      for (const v of succ.get(u) ?? []) {
        indegree.set(v, (indegree.get(v) ?? 0) - 1);
        if ((indegree.get(v) ?? 0) === 0) {
          next.push(v);
        }
      }
    }
    frontier = [...new Set(next)].sort((a, b) => a.localeCompare(b));
  }

  return batches;
}

function buildPlan(
  tasks: ParsedTask[],
  preds: Map<string, string[]>,
  adj: Map<string, string[]>,
  nodes: string[],
): DagExecutionPlan {
  const parallelBatches = computeParallelBatches(nodes, preds, adj);
  const topologicalOrder = parallelBatches.flat();
  const dependencyGraph = buildDependencyGraph(tasks, preds, adj);
  return { topologicalOrder, parallelBatches, dependencyGraph };
}

/**
 * Validates a workflow `dagDefinition` JSON and, if valid, returns a topological order,
 * parallel execution batches, and an explicit dependency graph.
 */
export function validateAndPlanDag(dagDefinition: unknown): DagValidationResult {
  const parsed = parseTasks(dagDefinition);
  if ("errors" in parsed) {
    return { ok: false, errors: parsed.errors };
  }

  const { tasks } = parsed;

  const dupErrors = findDuplicateTaskIds(tasks);
  if (dupErrors.length) {
    return { ok: false, errors: dupErrors };
  }

  const idSet = new Set(tasks.map((t) => t.taskId));
  const missingErrors = findMissingDependencies(tasks, idSet);
  if (missingErrors.length) {
    return { ok: false, errors: missingErrors };
  }

  const { adj, nodes } = buildAdjacency(tasks);
  const preds = buildPredecessors(tasks);

  const cycle = findCycleWithDfs(nodes, adj);
  if (cycle !== null && cycle.length > 0) {
    return {
      ok: false,
      errors: [
        {
          code: "CYCLE",
          message: "DAG contains a cycle",
          cycle,
        },
      ],
    };
  }

  const plan = buildPlan(tasks, preds, adj, nodes);
  return { ok: true, plan };
}
