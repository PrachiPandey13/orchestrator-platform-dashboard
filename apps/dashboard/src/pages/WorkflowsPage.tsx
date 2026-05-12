import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link, useNavigate } from "react-router-dom";
import { executeWorkflow, fetchWorkflows } from "../api/workflow-api";
import { errorMessage } from "../lib/errors";
import { formatDateTime } from "../lib/formatTime";
export function WorkflowsPage() {
  const qc = useQueryClient();
  const navigate = useNavigate();
  const q = useQuery({ queryKey: ["workflows"], queryFn: fetchWorkflows });

  const run = useMutation({
    mutationFn: (workflowId: string) => executeWorkflow(workflowId),
    onSuccess: (data, workflowId) => {
      void qc.invalidateQueries({ queryKey: ["workflows"] });
      navigate(`/workflows/${workflowId}/executions/${data.execution.id}`);
    },
  });

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold text-white">Workflows</h1>
          <p className="mt-1 text-sm text-slate-400">Your definitions. Run creates a new execution.</p>
        </div>
        <Link
          to="/workflows/new"
          className="rounded bg-sky-700 px-3 py-2 text-sm font-medium text-white hover:bg-sky-600"
        >
          New workflow
        </Link>
      </div>

      {q.isPending && <p className="text-sm text-slate-500">Loading workflows…</p>}
      {q.isError && <p className="text-sm text-red-400">{errorMessage(q.error)}</p>}

      {q.isSuccess && q.data.workflows.length === 0 && (
        <p className="rounded border border-slate-800 bg-slate-900/40 p-4 text-sm text-slate-400">
          No workflows yet.{" "}
          <Link to="/workflows/new" className="text-sky-400 hover:underline">
            Create one
          </Link>
          .
        </p>
      )}

      {q.isSuccess && q.data.workflows.length > 0 && (
        <div className="overflow-x-auto rounded-lg border border-slate-800">
          <table className="min-w-full divide-y divide-slate-800 text-sm">
            <thead className="bg-slate-900/80">
              <tr>
                <th className="px-3 py-2 text-left font-medium text-slate-400">Name</th>
                <th className="px-3 py-2 text-left font-medium text-slate-400">Status</th>
                <th className="px-3 py-2 text-left font-medium text-slate-400">Updated</th>
                <th className="px-3 py-2 text-right font-medium text-slate-400">Actions</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800 bg-slate-950/40">
              {q.data.workflows.map((w) => (
                <tr key={w.id}>
                  <td className="px-3 py-2 font-medium text-slate-100">{w.name}</td>
                  <td className="px-3 py-2 text-slate-300">{w.status}</td>
                  <td className="px-3 py-2 text-slate-400">{formatDateTime(w.updatedAt)}</td>
                  <td className="px-3 py-2 text-right">
                    <button
                      type="button"
                      disabled={run.isPending || !w.dagDefinition}
                      title={!w.dagDefinition ? "Add a DAG definition before running" : undefined}
                      className="rounded bg-slate-800 px-2 py-1 text-xs text-slate-100 hover:bg-slate-700 disabled:cursor-not-allowed disabled:opacity-40"
                      onClick={() => run.mutate(w.id)}
                    >
                      {run.isPending && run.variables === w.id ? "Starting…" : "Run"}
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}

      {run.isError && (
        <p className="text-sm text-red-400" role="alert">
          {errorMessage(run.error)}
        </p>
      )}
    </div>
  );
}
