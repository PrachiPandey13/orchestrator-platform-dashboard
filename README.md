# Orchestrator Platform

Distributed **workflow orchestration** platform: users define DAGs, the **API gateway** persists state and dispatches work over **Kafka**, **workers** execute tasks and emit lifecycle events, and the gateway reconciles **PostgreSQL** with **order-safe** Kafka consumption. **Redis** backs worker heartbeats and task locks. A **scheduler** service fires cron-driven runs against the same database and dispatch path. An **operator dashboard** (`apps/dashboard`) provides a browser UI on top of the same authenticated APIs.

**Status (MVP):** Core HTTP APIs (auth, workflows, executions), Kafka topics and consumers, worker simulation, workflow schedules, OpenAPI `/docs`, Docker Compose for infra + optional app images, health checks, graceful shutdown, repo-root **`npm run infra:up`** / **`npm run dev:all`**, and a **React + Vite operator dashboard** for day-to-day operations.

**License:** [MIT](LICENSE).

---

## Architecture (summary)

| Layer | Role |
| ----- | ---- |
| **api-gateway** | HTTP API, Prisma/Postgres, JWT auth, Kafka producer + consumer (task lifecycle), Redis, Swagger at `/docs` |
| **worker-service** | Kafka consumer (`task.queued`), Redis locks + heartbeats, producer for `task.started` / completed / failed |
| **scheduler-service** | Cron evaluation, HTTP API for schedules (`/docs`), shared Prisma schema, Kafka dispatch |
| **dashboard** (`apps/dashboard`) | React + TypeScript + Vite operator UI: auth, workflows, execution monitoring with DAG visualization, worker health views |
| **packages/shared** | Kafka helpers, Redis helpers, topic names, shared types |
| **Infrastructure** | Postgres, Redis, Redpanda (Kafka-compatible) via Docker Compose |

### Request and event flow (ASCII)

```
  Clients (HTTP / operator dashboard)      Kafka (Redpanda)                 Data stores
        |                                  |                              |
        v                                  |                              |
 +--------------+    dispatch / events     |     +------------------+       |
 |  API Gateway | ------------------------>|---->|  worker-service  |       |
 |  :3000     |    task.queued, etc.       |     |  (consumes work) |       |
 +------+-------+                           |     +---------+--------+       |
        |                                   |               |               |
        |         +-------------------------+               |               |
        |         |     task.started / completed / failed   |               |
        |         +-------------------------+               |               |
        |                     |                            |               |
        v                     v                            v               v
 +--------------+    +--------------+              +-----------+   +---------+
 |   Postgres   |<--- | API Gateway  |              |   Redis   |   | (same) |
 |  (Prisma)    |     |  consumer    |              | heartbeats|   | locks   |
 +--------------+     +--------------+              +-----------+   +---------+
```

Schedules: **Client → scheduler-service** (JWT) → **Postgres** + **Kafka** (`workflow` dispatch path aligned with gateway).

**Operator UI:** the dashboard calls **api-gateway** over HTTP (JWT); workers and Kafka remain server-side as shown above.

---

## System components

| Path | Description |
| ---- | ----------- |
| `services/api-gateway` | Fastify app, Prisma migrations, workflow execution APIs |
| `services/worker-service` | Node worker + small HTTP server for `/health` on port **9090** (configurable) |
| `services/scheduler-service` | Fastify + cron loop, port **3001** by default |
| `apps/dashboard` | Operator UI: Vite + React + TypeScript + Tailwind; see [Operator dashboard](#operator-dashboard-appsdashboard) |
| `packages/shared` | Kafka/Redis utilities used by all services |
| `infrastructure/docker` | `docker-compose.yml` (Postgres, Redis, Redpanda; optional `--profile apps`) |
| `scripts/wait-for-infra.mjs` | TCP readiness for local `dev:all` |

---

## Tech stack

- **Runtime:** Node.js 20+
- **API:** Fastify 5, **Zod** validation, **@fastify/jwt**, OpenAPI static specs + Swagger UI
- **Data:** **PostgreSQL** + **Prisma** (migrations live in `api-gateway`)
- **Messaging:** **Kafka** (dev: **Redpanda**)
- **Cache / coordination:** **Redis** (**ioredis**)
- **Containers:** Docker, Docker Compose
- **Operator UI:** React 18, TypeScript, Vite, Tailwind CSS, React Router, TanStack Query, React Flow (DAG canvas)
- **Observability:** Structured logging (pino-style), correlation IDs; room to grow for metrics/tracing

---

## Operator dashboard (`apps/dashboard`)

Browser-based **operator console** for the same **JWT-authenticated** surface as `curl` or Swagger: sign in, manage workflow definitions, start runs, watch execution and per-task status, and inspect worker heartbeats plus optional worker HTTP health checks.

- **`apps/dashboard`** — self-contained Vite app; configuration via `apps/dashboard/.env.example` (`VITE_API_BASE_URL`, `VITE_WORKER_HEALTH_BASE_URL`).
- **React + TypeScript + Vite** — fast local dev, strict typing, small production bundle.
- **DAG visualization** — React Flow graph of tasks and dependencies, colored by task status during an execution.
- **Workflow execution monitoring** — polling execution snapshots, run metadata, and a task table (status, retries, timestamps, worker id when present).
- **Worker health monitoring** — gateway `GET /workers` (Redis heartbeats) and worker process `/health` / `/health/ready` (in dev, Vite proxies `/worker-health` to avoid browser CORS to port **9090**).
- **Auth / login** — signup and login against `POST /auth/signup` and `POST /auth/login`; JWT stored for subsequent API calls.

More detail: [`apps/dashboard/README.md`](apps/dashboard/README.md).

### Run the dashboard locally

With **api-gateway** (and typically **worker-service**) already running, from the **repository root**:

```bash
npm install --prefix apps/dashboard
npm run dev:dashboard
```

Then open **[http://localhost:5173](http://localhost:5173)** (Vite default). The gateway should allow the dashboard origin via CORS in development.

### Screenshots (placeholders)

_Add imagery here when you have a stable UI capture (e.g. after a demo seed). Suggested shots:_

- [ ] Overview — gateway health cards and workflow count
- [ ] Workflows list — status column and **Run** action
- [ ] Execution detail — DAG canvas + task table
- [ ] Worker health — Redis heartbeats and process readiness

---

## Security and secrets (read before pushing to GitHub)

- **Never commit** `.env`, real `DATABASE_URL`, or production **JWT** secrets. This repo’s **`.gitignore`** ignores `.env` and `.env.*` while allowing **`.env.example`**.
- Copy each service’s **`.env.example`** → **`.env`** locally. If a secret was ever committed, **rotate** it and run `git rm --cached -- <path>` so history no longer tracks the file (consider **BFG** or a fresh repo for serious leaks).
- Compose **dev placeholders** (e.g. default `JWT_SECRET` in `infrastructure/docker/docker-compose.yml`) are for **local only**; override in production.

---

## Prerequisites

Docker, Node.js **20+**, npm. Clone the repo, then install **root** and per-service dependencies as needed.

---

## Local setup

### 1. Install and start infrastructure

From the **repository root**:

```bash
npm install
npm run infra:up
```

Starts **Postgres**, **Redis**, and **Redpanda**. Host processes use Kafka at **`127.0.0.1:19092`** (external listener). Containers on the Compose network use **`redpanda:9092`**.

### 2. Environment files

Copy **`.env.example` → `.env`** in each service you run:

- `services/api-gateway/.env.example`
- `services/worker-service/.env.example`
- `services/scheduler-service/.env.example`
- `apps/dashboard/.env.example` (optional; defaults target local gateway **:3000** and worker health **:9090**)

**`JWT_SECRET`** must be **≥ 32 characters** and **match** between **api-gateway** and **scheduler-service** if you call the scheduler API with gateway-issued JWTs.

### 3. Database migrations

```bash
cd services/api-gateway
npm install
npm run db:migrate:dev
```

### 4. Run all backend services (recommended for development)

```bash
# from repository root
npm run dev:all
```

This runs **`infra:up`**, waits for Postgres on the **host port** mapped in Compose (default **`127.0.0.1:55433`**; override with `WAIT_PG_PORT`), Redis (**6379**), and Kafka (**19092**), then starts **api-gateway**, **worker-service**, and **scheduler-service** concurrently (each with its own `cwd`, so each service loads its own **`.env`**).

### 5. Run the operator dashboard (optional)

In a **separate terminal** from `dev:all` (the UI does not need to be inside `concurrently`):

```bash
npm install --prefix apps/dashboard
npm run dev:dashboard
```

Open **[http://localhost:5173](http://localhost:5173)**. Use the same users as the gateway (sign up or log in). See [Operator dashboard](#operator-dashboard-appsdashboard) for capabilities and env notes.

### 6. Stop infrastructure

```bash
npm run infra:down
```

---

## Root npm scripts

| Script | Purpose |
| ------ | -------- |
| `npm run infra:up` | Start Postgres, Redis, Redpanda (`docker compose … up -d postgres redis redpanda`) |
| `npm run infra:down` | Tear down the Compose project (add `-v` to remove volumes if you want a clean DB) |
| `npm run dev:all` | Infra up → TCP wait script → `concurrently` all three `npm run dev` |
| `npm run dev:dashboard` | Vite dev server for `apps/dashboard` (expects gateway on **:3000** by default) |
| `npm run validate:stack` | Health + readiness on all three services, then `services/api-gateway` `test:e2e` |

**Wait script** (`scripts/wait-for-infra.mjs`): override with `WAIT_INFRA_TIMEOUT_MS`, `WAIT_PG_HOST`, `WAIT_PG_PORT`, `WAIT_REDIS_*`, `WAIT_KAFKA_*`.

---

## Health endpoints

| Service | Liveness | Readiness |
| ------- | --------- | --------- |
| **api-gateway** | `GET http://localhost:3000/health` | `GET …/health/ready` (Postgres + Redis) |
| **scheduler-service** | `GET http://localhost:3001/health` | `GET …/health/ready` |
| **worker-service** | `GET http://localhost:9090/health` | `GET …/health/ready` |

---

## Graceful shutdown

- **api-gateway:** `SIGINT` / `SIGTERM` → `app.close()` → onClose hooks disconnect Kafka, Redis, and Prisma.
- **scheduler-service:** HTTP close → stop cron loop → Kafka producer disconnect → Prisma disconnect.
- **worker-service:** stop health HTTP → Kafka consumer/producer → Redis heartbeat cleanup → Redis quit.

---

## Workflow execution overview

1. Authenticate: `POST /auth/signup` or `POST /auth/login` → JWT (`token` in JSON).
2. Create a workflow: `POST /workflows` with a `dagDefinition` (tasks, `taskId`, `dependsOn`, etc.).
3. Execute: `POST /workflows/:id/execute` → **202** with execution and task rows; gateway publishes **`task.queued`** (and related) to Kafka.
4. **worker-service** claims work (Redis lock), publishes **`task.started`**, then **`task.completed`** or **`task.failed`**.
5. **api-gateway** consumer updates Postgres in an **order-safe** way (events may arrive on different topics out of order).

**Full stack validation** (health + readiness + same E2E flow), from **repo root**:

```bash
npm run validate:stack
```

**E2E script only** (with gateway, DB, Kafka, worker running):

```bash
cd services/api-gateway
npm run test:e2e
```

Step-by-step **curl / Postman**, retry/DLQ notes, and **rpk** examples: [docs/DISTRIBUTED_WORKFLOW_VALIDATION.md](docs/DISTRIBUTED_WORKFLOW_VALIDATION.md).

**Idempotency verification:**

```bash
cd services/api-gateway
npm run verify:idempotency
```

---

## Kafka, Redis, and Postgres

- **Postgres:** System of record for users, workflows, executions, tasks, schedules. **Prisma** schema and migrations live under **`services/api-gateway/prisma`**.
- **Kafka:** Decouples dispatch from execution; topics include `task.queued`, `task.started`, `task.completed`, `task.failed`, `task.dlq`, workflow lifecycle topics (see `packages/shared`).
- **Redis:** Worker heartbeats (`GET /workers` on gateway), per-task execution locks to avoid duplicate processing.

---

## API documentation (Swagger)

| Service | URL |
| ------- | ----- |
| **api-gateway** | [http://localhost:3000/docs](http://localhost:3000/docs) |
| **scheduler-service** | [http://localhost:3001/docs](http://localhost:3001/docs) |

Use **Authorize** with the JWT string from login/signup (field **`token`**; do not type `Bearer ` in the Swagger value field).

---

## Environment variables (reference)

### api-gateway (`services/api-gateway`)

| Variable | Required | Notes |
| -------- | -------- | ----- |
| `NODE_ENV` | no | `development` default |
| `HOST` / `PORT` | no | `0.0.0.0` / `3000` |
| `DATABASE_URL` | yes | PostgreSQL URL for Prisma; repo **`.env.example`** uses host **`127.0.0.1:55433`** (Compose mapping); use **`5432`** for a default local Postgres |
| `JWT_SECRET` | yes | ≥ 32 characters |
| `KAFKA_BROKERS` | no | Use **`127.0.0.1:19092`** with repo Compose on host |
| `KAFKA_CLIENT_ID`, `KAFKA_CONSUMER_GROUP`, `KAFKA_REPLICATION_FACTOR` | no | See `.env.example` |
| `REDIS_URL` | no | e.g. `redis://127.0.0.1:6379` |

### worker-service

| Variable | Required | Notes |
| -------- | -------- | ----- |
| `HEALTH_HOST` / `HEALTH_PORT` | no | Default `0.0.0.0` / **9090** |
| `REDIS_URL`, `KAFKA_BROKERS`, … | no | See `.env.example` |
| `LOCAL_TASK_FAILURE_RATE` | no | `0`…`1` for simulated failures |

### scheduler-service

| Variable | Required | Notes |
| -------- | -------- | ----- |
| `PORT` | no | **3001** default (overrides inherited `PORT` when `.env` is loaded) |
| `DATABASE_URL` | yes | Same logical DB as gateway; example uses **`127.0.0.1:55433`** in `.env.example` — change host/port to match your Postgres |
| `JWT_SECRET` | yes | Same signing secret as gateway for Bearer JWTs |

Also see **`infrastructure/docker/.env.example`** for Compose overrides.

---

## Database connectivity diagnostics (api-gateway)

If Prisma reports auth or connection errors, from **`services/api-gateway`** run:

```bash
npm run debug:db
```

Prints a **redacted** `DATABASE_URL` and tests **`pg`** connectivity (see `scripts/debug-database-connection.ts`).

---

## Docker Compose and production images

- **Infra only:** `npm run infra:up` (same as compose without `apps` profile).
- **Optional app stack:**  
  `docker compose -f infrastructure/docker/docker-compose.yml --profile apps up -d --build`

Build images from repo root:

```bash
docker build -f services/api-gateway/Dockerfile .
docker build -f services/worker-service/Dockerfile .
docker build -f services/scheduler-service/Dockerfile .
```

Details: **`README`** sections above and **`infrastructure/docker/docker-compose.yml`**. Root **`.dockerignore`** keeps build contexts small.

---

## Deployment roadmap (high level)

| Phase | Direction |
| ----- | ---------- |
| **Now** | Docker Compose for local and small demos; env-based config; health/readiness |
| **Next** | Harden secrets (secret manager), managed Postgres/Redis/Kafka, CI (build + test + migrate) |
| **Later** | Multi-region / scaling workers and gateway; **Kubernetes is explicitly out of scope for the current roadmap in this repository** (can be added by operators without changing core service boundaries) |

---

## Dead letter queue (`task.dlq`)

When a task exhausts retries, **api-gateway** marks the task failed in Postgres and publishes to **`task.dlq`** for downstream alerting or replay tooling.

---

## Manual service commands (without `dev:all`)

```bash
cd services/api-gateway && npm run dev
cd services/worker-service && npm run dev
cd services/scheduler-service && npm run dev
```

---

## First-time GitHub publish (checklist)

1. Confirm **no** `.env` files are staged: `git status`
2. If `.env` was tracked: `git rm --cached services/*/.env` and rotate secrets
3. Add remote and push (see commands below)

---

## First push — Git commands

Replace `YOUR_USER` / `orchestrator-platform` as needed.

```bash
cd /path/to/orchestrator-platform
git init
git add .
git status   # verify .env and node_modules are not listed
git commit -m "Initial commit: orchestrator platform MVP"
git branch -M main
git remote add origin https://github.com/YOUR_USER/orchestrator-platform.git
git push -u origin main
```

If the remote repo already exists empty:

```bash
git remote add origin https://github.com/YOUR_USER/orchestrator-platform.git
git push -u origin main
```

---

## Suggested GitHub metadata

| Field | Recommendation |
| ----- | ---------------- |
| **Repository name** | `orchestrator-platform` |
| **Description** | Distributed workflow orchestrator — Fastify API, Kafka workers, cron scheduler, Postgres, Redis, React operator dashboard; Docker Compose dev stack. |
| **Topics / tags** | `workflow-engine`, `orchestrator`, `fastify`, `kafka`, `postgresql`, `redis`, `prisma`, `typescript`, `react`, `vite`, `docker-compose`, `redpanda`, `distributed-systems`, `backend` |
