import { useQuery } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { getApiBase } from "../api/client";
import type { GatewayHealthResponse, GatewayReadyResponse } from "../api/types";
import { fetchWorkflows } from "../api/workflow-api";
import { errorMessage } from "../lib/errors";

async function fetchGatewayHealth(): Promise<GatewayHealthResponse> {
  const url = `${getApiBase()}/health`;
  const res = await fetch(url);
  const text = await res.text();
  const data = text ? (JSON.parse(text) as GatewayHealthResponse) : ({} as GatewayHealthResponse);
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return data;
}

async function fetchGatewayReady(): Promise<GatewayReadyResponse> {
  const url = `${getApiBase()}/health/ready`;
  const res = await fetch(url);
  const text = await res.text();
  const data = text ? (JSON.parse(text) as GatewayReadyResponse) : ({} as GatewayReadyResponse);
  if (!res.ok) {
    const err = new Error(`HTTP ${res.status}`) as Error & { body?: unknown };
    err.body = data;
    throw err;
  }
  return data;
}

export function DashboardPage() {
  const health = useQuery({ queryKey: ["health"], queryFn: fetchGatewayHealth });
  const ready = useQuery({ queryKey: ["health", "ready"], queryFn: fetchGatewayReady });
  const workflows = useQuery({ queryKey: ["workflows"], queryFn: fetchWorkflows });

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold text-white">Overview</h1>
        <p className="mt-1 text-sm text-slate-400">
          Operator view for the api-gateway at <code className="text-slate-300">{getApiBase()}</code>
        </p>
      </div>

      <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
        <section className="rounded-lg border border-slate-800 bg-slate-900/40 p-4">
          <h2 className="text-sm font-medium text-slate-300">Gateway liveness</h2>
          {health.isPending && <p className="mt-2 text-sm text-slate-500">Loading…</p>}
          {health.isError && (
            <p className="mt-2 text-sm text-red-400">{errorMessage(health.error)}</p>
          )}
          {health.isSuccess && (
            <dl className="mt-2 space-y-1 text-sm">
              <div className="flex justify-between gap-2">
                <dt className="text-slate-500">status</dt>
                <dd className="font-mono text-slate-200">{health.data.status}</dd>
              </div>
              <div className="flex justify-between gap-2">
                <dt className="text-slate-500">service</dt>
                <dd className="font-mono text-slate-200">{health.data.service}</dd>
              </div>
            </dl>
          )}
        </section>

        <section className="rounded-lg border border-slate-800 bg-slate-900/40 p-4">
          <h2 className="text-sm font-medium text-slate-300">Gateway readiness</h2>
          {ready.isPending && <p className="mt-2 text-sm text-slate-500">Loading…</p>}
          {ready.isError && (
            <p className="mt-2 text-sm text-amber-400">
              Not fully ready (expected if Postgres/Redis are down): {errorMessage(ready.error)}
            </p>
          )}
          {ready.isSuccess && (
            <dl className="mt-2 space-y-1 text-sm">
              <div className="flex justify-between gap-2">
                <dt className="text-slate-500">status</dt>
                <dd className="font-mono text-slate-200">{ready.data.status}</dd>
              </div>
              {ready.data.checks && (
                <div className="mt-2 border-t border-slate-800 pt-2">
                  <dt className="text-slate-500">checks</dt>
                  <dd className="mt-1 font-mono text-xs text-slate-300">
                    {Object.entries(ready.data.checks)
                      .map(([k, v]) => `${k}: ${v}`)
                      .join(" · ")}
                  </dd>
                </div>
              )}
            </dl>
          )}
        </section>

        <section className="rounded-lg border border-slate-800 bg-slate-900/40 p-4">
          <h2 className="text-sm font-medium text-slate-300">Workflows</h2>
          {workflows.isPending && <p className="mt-2 text-sm text-slate-500">Loading…</p>}
          {workflows.isError && (
            <p className="mt-2 text-sm text-red-400">{errorMessage(workflows.error)}</p>
          )}
          {workflows.isSuccess && (
            <p className="mt-2 text-2xl font-semibold text-white">{workflows.data.workflows.length}</p>
          )}
          <div className="mt-3 flex flex-wrap gap-2">
            <Link
              to="/workflows"
              className="rounded bg-slate-800 px-3 py-1.5 text-sm text-slate-100 hover:bg-slate-700"
            >
              Browse
            </Link>
            <Link
              to="/workflows/new"
              className="rounded bg-sky-700 px-3 py-1.5 text-sm text-white hover:bg-sky-600"
            >
              New workflow
            </Link>
          </div>
        </section>
      </div>

      <section className="rounded-lg border border-slate-800 bg-slate-900/40 p-4">
        <h2 className="text-sm font-medium text-slate-300">Shortcuts</h2>
        <ul className="mt-2 list-inside list-disc space-y-1 text-sm text-slate-400">
          <li>
            <Link className="text-sky-400 hover:underline" to="/workers/health">
              Worker heartbeats &amp; process health
            </Link>
          </li>
          <li>
            <Link className="text-sky-400 hover:underline" to="/workflows">
              Run or inspect workflows
            </Link>
          </li>
        </ul>
      </section>
    </div>
  );
}
