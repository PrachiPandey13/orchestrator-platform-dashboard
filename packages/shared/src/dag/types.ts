export type DagErrorCode =
  | "INVALID_SHAPE"
  | "DUPLICATE_TASK_ID"
  | "MISSING_DEPENDENCY"
  | "CYCLE";

export type DagError =
  | { code: "INVALID_SHAPE"; message: string }
  | { code: "DUPLICATE_TASK_ID"; taskId: string }
  | { code: "MISSING_DEPENDENCY"; taskId: string; missingDependency: string }
  | { code: "CYCLE"; message: string; cycle: string[] };

/** Directed edge: `from` must complete before `to` can start (matches `dependsOn`). */
export type DagEdge = { from: string; to: string };

export interface DependencyGraph {
  nodes: string[];
  edges: DagEdge[];
  /** taskId -> tasks that must finish before this task */
  predecessors: Record<string, string[]>;
  /** taskId -> tasks that directly depend on this task */
  successors: Record<string, string[]>;
}

export interface DagExecutionPlan {
  /** Single valid topological ordering (deterministic tie-break). */
  topologicalOrder: string[];
  /** Layers of tasks that may run concurrently; each batch after the previous completes. */
  parallelBatches: string[][];
  dependencyGraph: DependencyGraph;
}

export type DagValidationResult =
  | { ok: true; plan: DagExecutionPlan }
  | { ok: false; errors: DagError[] };
