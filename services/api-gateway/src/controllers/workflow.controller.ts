import type { FastifyReply, FastifyRequest } from "fastify";
import { getAuthUserId } from "../middleware/auth.middleware.js";
import type {
  CreateWorkflowBody,
  UpdateWorkflowBody,
  WorkflowExecutionParams,
  WorkflowIdParams,
} from "../schemas/workflow.schema.js";
import { executionService } from "../services/execution.service.js";
import { workflowService } from "../services/workflow.service.js";

export const workflowController = {
  async create(request: FastifyRequest, reply: FastifyReply) {
    const userId = getAuthUserId(request);
    const body = request.body as CreateWorkflowBody;
    const workflow = await workflowService.create(userId, body);
    return reply.status(201).send({ workflow });
  },

  async list(request: FastifyRequest, reply: FastifyReply) {
    const userId = getAuthUserId(request);
    const workflows = await workflowService.list(userId);
    return reply.send({ workflows });
  },

  async getById(request: FastifyRequest, reply: FastifyReply) {
    const userId = getAuthUserId(request);
    const params = request.params as WorkflowIdParams;
    const workflow = await workflowService.getById(userId, params.id);
    return reply.send({ workflow });
  },

  async update(request: FastifyRequest, reply: FastifyReply) {
    const userId = getAuthUserId(request);
    const params = request.params as WorkflowIdParams;
    const body = request.body as UpdateWorkflowBody;
    const workflow = await workflowService.update(userId, params.id, body);
    return reply.send({ workflow });
  },

  async remove(request: FastifyRequest, reply: FastifyReply) {
    const userId = getAuthUserId(request);
    const params = request.params as WorkflowIdParams;
    await workflowService.delete(userId, params.id);
    return reply.status(204).send();
  },

  async execute(request: FastifyRequest, reply: FastifyReply) {
    const ownerId = getAuthUserId(request);
    const params = request.params as WorkflowIdParams;
    const result = await executionService.executeWorkflow({
      workflowId: params.id,
      ownerId,
      correlationId: request.correlationId,
      log: request.log,
    });
    return reply.status(202).send(result);
  },

  async getExecution(request: FastifyRequest, reply: FastifyReply) {
    const ownerId = getAuthUserId(request);
    const params = request.params as WorkflowExecutionParams;
    const snapshot = await executionService.getExecutionForOwner({
      ownerId,
      workflowId: params.id,
      executionId: params.executionId,
    });
    return reply.send(snapshot);
  },
};
