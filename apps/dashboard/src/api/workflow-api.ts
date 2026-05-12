import { apiFetch } from "./client";
import type {
  ExecuteWorkflowResponse,
  ExecutionSnapshot,
  WorkerHeartbeat,
  Workflow,
} from "./types";

export async function fetchWorkflows(): Promise<{ workflows: Workflow[] }> {
  return apiFetch("/workflows");
}

export async function createWorkflow(body: {
  name: string;
  status?: string;
  dagDefinition?: Record<string, unknown>;
}): Promise<{ workflow: Workflow }> {
  return apiFetch("/workflows", { method: "POST", json: body });
}

export async function fetchWorkflow(id: string): Promise<{ workflow: Workflow }> {
  return apiFetch(`/workflows/${id}`);
}

export async function executeWorkflow(workflowId: string): Promise<ExecuteWorkflowResponse> {
  return apiFetch(`/workflows/${workflowId}/execute`, { method: "POST" });
}

export async function fetchExecution(
  workflowId: string,
  executionId: string,
): Promise<ExecutionSnapshot> {
  return apiFetch(`/workflows/${workflowId}/executions/${executionId}`);
}

export async function fetchWorkerHeartbeats(): Promise<{ workers: WorkerHeartbeat[] }> {
  return apiFetch("/workers");
}
