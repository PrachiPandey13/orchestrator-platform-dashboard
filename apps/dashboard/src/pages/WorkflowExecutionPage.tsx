import { useQuery } from "@tanstack/react-query";
import { useMemo } from "react";
import { Link, useParams } from "react-router-dom";
import type { DagDefinition } from "../api/types";
import { fetchExecution, fetchWorkflow } from "../api/workflow-api";
import { DagViewer } from "../components/DagViewer";
import { errorMessage } from "../lib/errors";
import { formatDateTime } from "../lib/formatTime";

export function WorkflowExecutionPage() {
  const { workflowId, executionId } = useParams<{
    workflowId: string;
    executionId: string;
  }>();

  const wfQuery = useQuery({
    queryKey: ["workflow", workflowId],
    queryFn: () => fetchWorkflow(workflowId!),
    enabled: !!workflowId,
  });

  const exQuery = useQuery({
    queryKey: ["execution", workflowId, executionId],
    queryFn: () => fetchExecution(workflowId!, executionId!),
    enabled: !!workflowId && !!executionId,
    refetchInterval: (query) => {
      const st = query.state.data?.execution.status;
      return st === "RUNNING" ? 2000 : false;
    },
  });

  const taskStatuses = useMemo(() => {
    const map: Record<string, string> = {};
    if (exQuery.data?.tasks) {
      for (const t of exQuery.data.tasks) {
        map[t.taskId] = t.status;
      }
    }
    return map;
  }, [exQuery.data?.tasks]);

  const dag = wfQuery.data?.workflow.dagDefinition as DagDefinition | null | undefined;

  if (!workflowId || !executionId) {
    return <p className="text-sm text-red-400">Missing route parameters.</p>;
  }

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center gap-2 text-sm text-slate-400">
        <Link to="/workflows" className="text-sky-400 hover:underline">
          Workflows
        </Link>
        <span>/</span>
        <span className="font-mono text-xs text-slate-500">{executionId}</span>
      </div>

      {wfQuery.isPending && <p className="text-sm text-slate-500">Loading workflow…</p>}
      {wfQuery.isError && (
        <p className="text-sm text-red-400">{errorMessage(wfQuery.error)}</p>
      )}

      {exQuery.isPending && <p className="text-sm text-slate-500">Loading execution…</p>}
      {exQuery.isError && (
        <p className="text-sm text-red-400">{errorMessage(exQuery.error)}</p>
      )}

      {exQuery.isSuccess && (
        <>
          <div>
            <h1 className="text-xl font-semibold text-white">Execution</h1>
            {wfQuery.isSuccess && (
              <p className="mt-1 text-sm text-slate-300">
                Workflow{" "}
                <span className="font-medium text-white">{wfQuery.data.workflow.name}</span>
                <span className="text-slate-500"> · </span>
                <span className="text-slate-400">definition status: {wfQuery.data.workflow.status}</span>
              </p>
            )}
            <p className="mt-1 text-sm text-slate-400">
              Polling while status is <code className="text-slate-300">RUNNING</code>.
            </p>
          </div>

          <section className="rounded-lg border border-slate-800 bg-slate-900/40 p-4">
            <h2 className="text-sm font-medium text-slate-300">Run summary</h2>
            <dl className="mt-3 grid gap-2 text-sm sm:grid-cols-2">
              <div>
                <dt className="text-slate-500">Execution status</dt>
                <dd className="font-medium text-slate-100">{exQuery.data.execution.status}</dd>
              </div>
              <div>
                <dt className="text-slate-500">Workflow ID</dt>
                <dd className="break-all font-mono text-xs text-slate-300">
                  {exQuery.data.execution.workflowId}
                </dd>
              </div>
              <div>
                <dt className="text-slate-500">Started</dt>
                <dd className="text-slate-300">{formatDateTime(exQuery.data.execution.startedAt)}</dd>
              </div>
              <div>
                <dt className="text-slate-500">Completed</dt>
                <dd className="text-slate-300">{formatDateTime(exQuery.data.execution.completedAt)}</dd>
              </div>
              {exQuery.data.execution.correlationId != null &&
                exQuery.data.execution.correlationId !== "" && (
                  <div className="sm:col-span-2">
                    <dt className="text-slate-500">Correlation</dt>
                    <dd className="break-all font-mono text-xs text-slate-300">
                      {exQuery.data.execution.correlationId}
                    </dd>
                  </div>
                )}
            </dl>
          </section>

          <section className="rounded-lg border border-slate-800 bg-slate-900/40 p-4">
            <h2 className="text-sm font-medium text-slate-300">DAG</h2>
            {!dag?.tasks?.length && (
              <p className="mt-2 text-sm text-slate-500">No DAG definition on this workflow.</p>
            )}
            {!!dag?.tasks?.length && (
              <div className="mt-3">
                <DagViewer dag={dag} taskStatuses={taskStatuses} />
              </div>
            )}
          </section>

          <section className="rounded-lg border border-slate-800 bg-slate-900/40 p-4">
            <h2 className="text-sm font-medium text-slate-300">Tasks</h2>
            <div className="mt-3 overflow-x-auto">
              <table className="min-w-full divide-y divide-slate-800 text-sm">
                <thead className="bg-slate-900/80">
                  <tr>
                    <th className="px-3 py-2 text-left font-medium text-slate-400">Task</th>
                    <th className="px-3 py-2 text-left font-medium text-slate-400">Status</th>
                    <th className="px-3 py-2 text-left font-medium text-slate-400">Retries</th>
                    <th className="px-3 py-2 text-left font-medium text-slate-400">Worker</th>
                    <th className="px-3 py-2 text-left font-medium text-slate-400">Started</th>
                    <th className="px-3 py-2 text-left font-medium text-slate-400">Completed</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800">
                  {exQuery.data.tasks.map((t) => (
                    <tr key={t.id}>
                      <td className="px-3 py-2 font-mono text-xs text-slate-100">{t.taskId}</td>
                      <td className="px-3 py-2 text-slate-300">{t.status}</td>
                      <td className="px-3 py-2 text-slate-300">{t.retryCount}</td>
                      <td className="px-3 py-2 font-mono text-xs text-slate-400">
                        {t.workerId ?? "—"}
                      </td>
                      <td className="px-3 py-2 text-slate-400">{formatDateTime(t.startedAt)}</td>
                      <td className="px-3 py-2 text-slate-400">{formatDateTime(t.completedAt)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
        </>
      )}
    </div>
  );
}
