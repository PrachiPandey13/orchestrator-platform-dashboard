-- DropIndex (old non-unique index still useful alongside unique — keep workflow_execution_id index)
-- AddUniqueConstraint: one row per task per workflow execution
CREATE UNIQUE INDEX "task_executions_workflow_execution_id_task_id_key" ON "task_executions"("workflow_execution_id", "task_id");

-- Align default task status with application lifecycle
ALTER TABLE "task_executions" ALTER COLUMN "status" SET DEFAULT 'QUEUED';
