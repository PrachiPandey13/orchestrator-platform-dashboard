-- AlterTable: users — role + drop updated_at (per Phase 2 User model)
ALTER TABLE "users" ADD COLUMN "role" TEXT NOT NULL DEFAULT 'USER';

ALTER TABLE "users" DROP COLUMN "updated_at";

-- AlterTable: workflows — owner_id, dag_definition, drop description
ALTER INDEX "workflows_user_id_idx" RENAME TO "workflows_owner_id_idx";

ALTER TABLE "workflows" RENAME COLUMN "user_id" TO "owner_id";

ALTER TABLE "workflows" DROP COLUMN "description";

ALTER TABLE "workflows" RENAME COLUMN "definition" TO "dag_definition";

ALTER TABLE "workflows" RENAME CONSTRAINT "workflows_user_id_fkey" TO "workflows_owner_id_fkey";

-- CreateTable
CREATE TABLE "workflow_executions" (
    "id" TEXT NOT NULL,
    "workflow_id" TEXT NOT NULL,
    "status" TEXT NOT NULL DEFAULT 'pending',
    "started_at" TIMESTAMP(3),
    "completed_at" TIMESTAMP(3),

    CONSTRAINT "workflow_executions_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "task_executions" (
    "id" TEXT NOT NULL,
    "workflow_execution_id" TEXT NOT NULL,
    "task_id" TEXT NOT NULL,
    "status" TEXT NOT NULL DEFAULT 'pending',
    "retry_count" INTEGER NOT NULL DEFAULT 0,
    "worker_id" TEXT,
    "started_at" TIMESTAMP(3),
    "completed_at" TIMESTAMP(3),

    CONSTRAINT "task_executions_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE INDEX "workflow_executions_workflow_id_idx" ON "workflow_executions"("workflow_id");

-- CreateIndex
CREATE INDEX "task_executions_workflow_execution_id_idx" ON "task_executions"("workflow_execution_id");

-- AddForeignKey
ALTER TABLE "workflow_executions" ADD CONSTRAINT "workflow_executions_workflow_id_fkey" FOREIGN KEY ("workflow_id") REFERENCES "workflows"("id") ON DELETE CASCADE ON UPDATE CASCADE;

-- AddForeignKey
ALTER TABLE "task_executions" ADD CONSTRAINT "task_executions_workflow_execution_id_fkey" FOREIGN KEY ("workflow_execution_id") REFERENCES "workflow_executions"("id") ON DELETE CASCADE ON UPDATE CASCADE;
