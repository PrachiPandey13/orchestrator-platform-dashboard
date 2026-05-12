import { z } from "zod";

/** DAG document: e.g. `{ "name": "...", "tasks": [...] }` with taskId, dependsOn, type, retry, etc. */
export const createWorkflowBodySchema = z.object({
  name: z.string().min(1).max(255),
  status: z.string().max(64).optional(),
  dagDefinition: z.record(z.string(), z.unknown()).optional(),
});

export const updateWorkflowBodySchema = z.object({
  name: z.string().min(1).max(255).optional(),
  status: z.string().max(64).optional(),
  dagDefinition: z.record(z.string(), z.unknown()).nullable().optional(),
});

export const workflowIdParamsSchema = z.object({
  id: z.string().uuid(),
});

export const workflowExecutionParamsSchema = z.object({
  id: z.string().uuid(),
  executionId: z.string().uuid(),
});

export type CreateWorkflowBody = z.infer<typeof createWorkflowBodySchema>;
export type UpdateWorkflowBody = z.infer<typeof updateWorkflowBodySchema>;
export type WorkflowIdParams = z.infer<typeof workflowIdParamsSchema>;
export type WorkflowExecutionParams = z.infer<typeof workflowExecutionParamsSchema>;
