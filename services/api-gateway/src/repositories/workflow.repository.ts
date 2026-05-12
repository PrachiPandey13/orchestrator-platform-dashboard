import type { Prisma, Workflow } from "@prisma/client";
import { prisma } from "../lib/prisma.js";

export class WorkflowRepository {
  async create(data: Prisma.WorkflowCreateInput): Promise<Workflow> {
    return prisma.workflow.create({ data });
  }

  async findManyByOwnerId(ownerId: string): Promise<Workflow[]> {
    return prisma.workflow.findMany({
      where: { ownerId },
      orderBy: { updatedAt: "desc" },
    });
  }

  async findByIdAndOwnerId(
    id: string,
    ownerId: string,
  ): Promise<Workflow | null> {
    return prisma.workflow.findFirst({
      where: { id, ownerId },
    });
  }

  async update(
    id: string,
    ownerId: string,
    data: Prisma.WorkflowUpdateInput,
  ): Promise<Workflow | null> {
    const existing = await this.findByIdAndOwnerId(id, ownerId);
    if (!existing) return null;
    return prisma.workflow.update({
      where: { id },
      data,
    });
  }

  async delete(id: string, ownerId: string): Promise<Workflow | null> {
    const existing = await this.findByIdAndOwnerId(id, ownerId);
    if (!existing) return null;
    return prisma.workflow.delete({
      where: { id },
    });
  }
}

export const workflowRepository = new WorkflowRepository();
