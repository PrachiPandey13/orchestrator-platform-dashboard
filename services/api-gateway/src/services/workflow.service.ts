import { Prisma, type Workflow } from "@prisma/client";
import { AppError } from "../lib/http-error.js";
import { workflowRepository } from "../repositories/workflow.repository.js";
import type {
  CreateWorkflowBody,
  UpdateWorkflowBody,
} from "../schemas/workflow.schema.js";

export class WorkflowService {
  async create(ownerId: string, body: CreateWorkflowBody): Promise<Workflow> {
    const data: Prisma.WorkflowCreateInput = {
      name: body.name,
      status: body.status ?? "draft",
      dagDefinition:
        body.dagDefinition === undefined
          ? undefined
          : (body.dagDefinition as Prisma.InputJsonValue),
      owner: { connect: { id: ownerId } },
    };
    return workflowRepository.create(data);
  }

  async list(ownerId: string): Promise<Workflow[]> {
    return workflowRepository.findManyByOwnerId(ownerId);
  }

  async getById(ownerId: string, id: string): Promise<Workflow> {
    const workflow = await workflowRepository.findByIdAndOwnerId(id, ownerId);
    if (!workflow) {
      throw new AppError("Workflow not found", 404, "WORKFLOW_NOT_FOUND");
    }
    return workflow;
  }

  async update(
    ownerId: string,
    id: string,
    body: UpdateWorkflowBody,
  ): Promise<Workflow> {
    const data: Prisma.WorkflowUpdateInput = {};
    if (body.name !== undefined) data.name = body.name;
    if (body.status !== undefined) data.status = body.status;
    if (body.dagDefinition !== undefined) {
      data.dagDefinition =
        body.dagDefinition === null
          ? Prisma.DbNull
          : (body.dagDefinition as Prisma.InputJsonValue);
    }

    if (Object.keys(data).length === 0) {
      throw new AppError("No fields to update", 400, "EMPTY_UPDATE");
    }

    const updated = await workflowRepository.update(id, ownerId, data);
    if (!updated) {
      throw new AppError("Workflow not found", 404, "WORKFLOW_NOT_FOUND");
    }
    return updated;
  }

  async delete(ownerId: string, id: string): Promise<void> {
    const removed = await workflowRepository.delete(id, ownerId);
    if (!removed) {
      throw new AppError("Workflow not found", 404, "WORKFLOW_NOT_FOUND");
    }
  }
}

export const workflowService = new WorkflowService();
