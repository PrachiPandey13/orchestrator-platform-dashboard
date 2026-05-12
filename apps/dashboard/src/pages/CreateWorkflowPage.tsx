import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { useNavigate } from "react-router-dom";
import { createWorkflow } from "../api/workflow-api";
import { errorMessage } from "../lib/errors";

const DEFAULT_DAG = `{
  "name": "demo",
  "tasks": [
    { "taskId": "a", "type": "noop" },
    { "taskId": "b", "type": "noop", "dependsOn": ["a"] }
  ]
}`;

export function CreateWorkflowPage() {
  const navigate = useNavigate();
  const qc = useQueryClient();
  const [name, setName] = useState("My workflow");
  const [status, setStatus] = useState("draft");
  const [dagJson, setDagJson] = useState(DEFAULT_DAG);

  const m = useMutation({
    mutationFn: async () => {
      let dagDefinition: Record<string, unknown> | undefined;
      const trimmed = dagJson.trim();
      if (trimmed.length > 0) {
        try {
          dagDefinition = JSON.parse(trimmed) as Record<string, unknown>;
        } catch {
          throw new Error("DAG JSON is invalid");
        }
      }
      return createWorkflow({
        name: name.trim(),
        status: status.trim() || undefined,
        dagDefinition,
      });
    },
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ["workflows"] });
      navigate("/workflows");
    },
  });

  return (
    <div className="mx-auto max-w-2xl space-y-4">
      <div>
        <h1 className="text-xl font-semibold text-white">New workflow</h1>
        <p className="mt-1 text-sm text-slate-400">
          Creates a workflow via <code className="text-slate-300">POST /workflows</code>.
        </p>
      </div>

      <div className="space-y-3 rounded-lg border border-slate-800 bg-slate-900/40 p-4">
        <div>
          <label className="block text-xs font-medium uppercase tracking-wide text-slate-500">
            Name
          </label>
          <input
            className="mt-1 w-full rounded border border-slate-700 bg-slate-950 px-3 py-2 text-sm"
            value={name}
            onChange={(e) => setName(e.target.value)}
          />
        </div>
        <div>
          <label className="block text-xs font-medium uppercase tracking-wide text-slate-500">
            Status (optional)
          </label>
          <input
            className="mt-1 w-full rounded border border-slate-700 bg-slate-950 px-3 py-2 text-sm"
            value={status}
            onChange={(e) => setStatus(e.target.value)}
            placeholder="draft"
          />
        </div>
        <div>
          <label className="block text-xs font-medium uppercase tracking-wide text-slate-500">
            DAG JSON
          </label>
          <textarea
            className="mt-1 h-56 w-full rounded border border-slate-700 bg-slate-950 px-3 py-2 font-mono text-xs leading-relaxed"
            value={dagJson}
            onChange={(e) => setDagJson(e.target.value)}
            spellCheck={false}
          />
        </div>
      </div>

      {m.isError && <p className="text-sm text-red-400">{errorMessage(m.error)}</p>}

      <div className="flex gap-2">
        <button
          type="button"
          disabled={m.isPending || !name.trim()}
          className="rounded bg-sky-700 px-4 py-2 text-sm font-medium text-white hover:bg-sky-600 disabled:opacity-50"
          onClick={() => m.mutate()}
        >
          {m.isPending ? "Creating…" : "Create workflow"}
        </button>
        <button
          type="button"
          className="rounded border border-slate-600 px-4 py-2 text-sm text-slate-200 hover:bg-slate-800"
          onClick={() => navigate("/workflows")}
        >
          Cancel
        </button>
      </div>
    </div>
  );
}
