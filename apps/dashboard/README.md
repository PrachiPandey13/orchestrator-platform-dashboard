# Operator dashboard

React + TypeScript + Vite + Tailwind UI for the **api-gateway** (`services/api-gateway`). It uses JWT auth (same users as the gateway), lists and creates workflows, starts runs, polls execution state with a DAG view, and surfaces worker heartbeats plus optional worker HTTP health checks.

## Prerequisites

- Node.js 20+
- Running **Postgres**, **Redis**, **Redpanda (Kafka)**, and **api-gateway** (see repo root `README.md`)
- For worker HTTP probes from the browser in **local dev**, the Vite dev server proxies `/worker-health/*` to `http://127.0.0.1:9090` so you avoid CORS issues. Production builds call `VITE_WORKER_HEALTH_BASE_URL` directly; the worker must allow that origin or you rely only on `GET /workers` via the gateway.

## Configuration

Copy `.env.example` to `.env` in this folder (optional; defaults match local dev):

| Variable | Purpose |
| -------- | ------- |
| `VITE_API_BASE_URL` | api-gateway origin (default `http://localhost:3000`) |
| `VITE_WORKER_HEALTH_BASE_URL` | Worker health HTTP server (default `http://localhost:9090`; used outside dev or when not using the proxy) |

The gateway enables CORS with `origin: true`, so the dashboard on `http://localhost:5173` can call the gateway cross-origin.

## Install and run

From **this directory**:

```bash
npm install
npm run dev
```

Or from the **repository root**:

```bash
npm install --prefix apps/dashboard
npm run dev:dashboard
```

Open **http://localhost:5173**, sign in or sign up against the gateway, then use Overview, Workflows, New workflow, an execution view (after **Run**), and **Workers** for heartbeats and `/health` probes.

## Build

```bash
npm run build
npm run preview
```

## Routes (authenticated)

| Path | Page |
| ---- | ---- |
| `/` | Overview (gateway health + workflow count) |
| `/workflows` | List workflows, **Run** → execution |
| `/workflows/new` | Create workflow (JSON DAG) |
| `/workflows/:workflowId/executions/:executionId` | Execution detail, DAG, task table |
| `/workers/health` | `GET /workers` + worker HTTP `/health` and `/health/ready` |

Public: `/login`.
