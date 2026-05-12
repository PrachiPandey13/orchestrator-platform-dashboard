export type Workflow = {
  id: string;
  ownerId: string;
  name: string;
  dagDefinition: Record<string, unknown> | null;
  status: string;
  createdAt: string;
  updatedAt: string;
};

export type TaskExecution = {
  id: string;
  workflowExecutionId: string;
  taskId: string;
  status: string;
  retryCount: number;
  workerId: string | null;
  startedAt: string | null;
  completedAt: string | null;
};

export type WorkflowExecution = {
  id: string;
  workflowId: string;
  correlationId?: string | null;
  status: string;
  startedAt: string | null;
  completedAt: string | null;
};

export type WorkerHeartbeat = {
  workerId: string;
  timestamp: string;
  activeTasks: number;
  status: "RUNNING" | "STOPPING" | string;
  hostname: string;
};

export type ExecutionSnapshot = {
  execution: WorkflowExecution;
  tasks: TaskExecution[];
};

export type ExecuteWorkflowResponse = {
  execution: WorkflowExecution;
  tasks: TaskExecution[];
  plan: {
    topologicalOrder: string[];
    parallelBatches: string[][];
  };
  mode: string;
  message: string;
};

export type GatewayHealthResponse = {
  status: string;
  service: string;
  timestamp: string;
};

export type GatewayReadyResponse = {
  status: string;
  checks?: Record<string, string>;
  error?: string;
};

export type WorkerProcessHealthResponse = {
  status: string;
  service?: string;
  timestamp?: string;
  checks?: Record<string, string>;
};

export type DagTask = {
  taskId: string;
  type?: string;
  dependsOn?: string[];
  retry?: unknown;
};

export type DagDefinition = {
  name?: string;
  tasks?: DagTask[];
};
