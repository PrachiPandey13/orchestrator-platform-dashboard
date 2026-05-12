import { useQuery } from "@tanstack/react-query";
import { workerHealthUrl } from "../api/client";
import type { WorkerProcessHealthResponse } from "../api/types";
import { fetchWorkerHeartbeats } from "../api/workflow-api";
import { errorMessage } from "../lib/errors";
import { formatDateTime } from "../lib/formatTime";

async function fetchWorkerProcessHealth(): Promise<WorkerProcessHealthResponse> {
  const url = workerHealthUrl("/health");
  const res = await fetch(url);
  const text = await res.text();
  const data = text
    ? (JSON.parse(text) as WorkerProcessHealthResponse)
    : ({} as WorkerProcessHealthResponse);
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return data;
}

async function fetchWorkerReady(): Promise<WorkerProcessHealthResponse> {
  const url = workerHealthUrl("/health/ready");
  const res = await fetch(url);
  const text = await res.text();
  const data = text
    ? (JSON.parse(text) as WorkerProcessHealthResponse)
    : ({} as WorkerProcessHealthResponse);
  if (!res.ok) {
    const err = new Error(`HTTP ${res.status}`) as Error & { body?: unknown };
    err.body = data;
    throw err;
  }
  return data;
}

export function WorkerHealthPage() {
  const heartbeats = useQuery({ queryKey: ["workers", "heartbeats"], queryFn: fetchWorkerHeartbeats });
  const process = useQuery({ queryKey: ["workers", "process", "health"], queryFn: fetchWorkerProcessHealth });
  const ready = useQuery({ queryKey: ["workers", "process", "ready"], queryFn: fetchWorkerReady });

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold text-white">Worker health</h1>
        <p className="mt-1 text-sm text-slate-400">
          Redis heartbeats from the gateway (<code className="text-slate-300">GET /workers</code>) and HTTP
          probes to the worker process. In dev, HTTP probes use the Vite proxy path{" "}
          <code className="text-slate-300">/worker-health</code>.
        </p>
      </div>

      <section className="rounded-lg border border-slate-800 bg-slate-900/40 p-4">
        <h2 className="text-sm font-medium text-slate-300">Worker process</h2>
        {process.isPending && <p className="mt-2 text-sm text-slate-500">Loading /health…</p>}
        {process.isError && (
          <p className="mt-2 text-sm text-amber-400">
            Could not reach worker HTTP (CORS or service down): {errorMessage(process.error)}
          </p>
        )}
        {process.isSuccess && (
          <dl className="mt-2 space-y-1 text-sm">
            <div className="flex justify-between gap-2">
              <dt className="text-slate-500">GET /health</dt>
              <dd className="font-mono text-slate-200">{process.data.status}</dd>
            </div>
            {process.data.service && (
              <div className="flex justify-between gap-2">
                <dt className="text-slate-500">service</dt>
                <dd className="font-mono text-slate-200">{process.data.service}</dd>
              </div>
            )}
            {process.data.timestamp && (
              <div className="flex justify-between gap-2">
                <dt className="text-slate-500">timestamp</dt>
                <dd className="text-slate-300">{formatDateTime(process.data.timestamp)}</dd>
              </div>
            )}
          </dl>
        )}

        <div className="mt-4 border-t border-slate-800 pt-4">
          <h3 className="text-xs font-medium uppercase tracking-wide text-slate-500">Readiness</h3>
          {ready.isPending && <p className="mt-2 text-sm text-slate-500">Loading /health/ready…</p>}
          {ready.isError && (
            <p className="mt-2 text-sm text-amber-400">
              Not ready or unreachable: {errorMessage(ready.error)}
            </p>
          )}
          {ready.isSuccess && (
            <dl className="mt-2 space-y-1 text-sm">
              <div className="flex justify-between gap-2">
                <dt className="text-slate-500">status</dt>
                <dd className="font-mono text-slate-200">{ready.data.status}</dd>
              </div>
              {ready.data.checks && (
                <dd className="font-mono text-xs text-slate-300">
                  {Object.entries(ready.data.checks)
                    .map(([k, v]) => `${k}: ${v}`)
                    .join(" · ")}
                </dd>
              )}
            </dl>
          )}
        </div>
      </section>

      <section className="rounded-lg border border-slate-800 bg-slate-900/40 p-4">
        <h2 className="text-sm font-medium text-slate-300">Redis heartbeats</h2>
        {heartbeats.isPending && <p className="mt-2 text-sm text-slate-500">Loading…</p>}
        {heartbeats.isError && (
          <p className="mt-2 text-sm text-red-400">{errorMessage(heartbeats.error)}</p>
        )}
        {heartbeats.isSuccess && heartbeats.data.workers.length === 0 && (
          <p className="mt-2 text-sm text-slate-500">No active worker heartbeats in Redis.</p>
        )}
        {heartbeats.isSuccess && heartbeats.data.workers.length > 0 && (
          <div className="mt-3 overflow-x-auto">
            <table className="min-w-full divide-y divide-slate-800 text-sm">
              <thead className="bg-slate-900/80">
                <tr>
                  <th className="px-3 py-2 text-left font-medium text-slate-400">Worker</th>
                  <th className="px-3 py-2 text-left font-medium text-slate-400">Host</th>
                  <th className="px-3 py-2 text-left font-medium text-slate-400">Status</th>
                  <th className="px-3 py-2 text-left font-medium text-slate-400">Active tasks</th>
                  <th className="px-3 py-2 text-left font-medium text-slate-400">Last beat</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800">
                {heartbeats.data.workers.map((w) => (
                  <tr key={w.workerId}>
                    <td className="max-w-[200px] truncate px-3 py-2 font-mono text-xs text-slate-100">
                      {w.workerId}
                    </td>
                    <td className="px-3 py-2 text-slate-300">{w.hostname}</td>
                    <td className="px-3 py-2 text-slate-300">{w.status}</td>
                    <td className="px-3 py-2 text-slate-300">{w.activeTasks}</td>
                    <td className="px-3 py-2 text-slate-400">{formatDateTime(w.timestamp)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </div>
  );
}
