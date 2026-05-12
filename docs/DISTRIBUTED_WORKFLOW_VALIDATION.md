# Distributed workflow validation

Run these checks **after** `npm run infra:up` and **`npm run dev:all`** (or the three services in separate terminals). Postgres host port defaults to **55433** in repo Compose; align `DATABASE_URL` in each service `.env`.

## Automated stack check

From the **repository root**:

```bash
npm run validate:stack
```

This probes **health** and **readiness** on api-gateway (**3000**), scheduler (**3001**), worker (**9090**), then runs **`npm run test:e2e`** in `services/api-gateway` (happy path: parallel DAG A,B → C, all tasks complete).

## Manual checklist (maps to MVP behavior)

| # | Check | How |
|---|--------|-----|
| 1 | `dev:all` starts gateway, worker, scheduler | Logs show listen **3000**, **9090** (health), **3001**; no crash loops |
| 2 | api-gateway liveness/readiness | `GET /health`, `GET /health/ready` (Postgres + Redis) |
| 3 | scheduler liveness/readiness | `GET /health`, `GET /health/ready` |
| 4 | worker liveness/readiness | `GET /health`, `GET /health/ready` (Kafka consumer + Redis) |
| 5 | Kafka | Gateway logs: producer connected, consumer on `task.started` / `task.completed` / `task.failed`; worker consumes `task.queued` |
| 6–8 | Execution path | Signup → create workflow → execute → poll snapshot: `workflow_execution` + `task_execution` rows move **QUEUED → RUNNING → COMPLETED** (or **FAILED** for failure tests) |
| 9 | Retries | DAG `retry.maxAttempts` = **N** allows **N − 1** requeues after failures (`retry_count` increments each `task.failed`); requeue while `retry_count < N` |
| 10 | DLQ | When `retry_count` reaches **N** on failure, task row → **FAILED**, gateway publishes **`task.dlq`**; workflow finalizes **FAILED** when appropriate |

## Sample workflow payload (minimal happy path)

Single linear task (no parallelism):

```json
{
  "name": "sample-linear",
  "dagDefinition": {
    "name": "sample-linear",
    "tasks": [
      { "taskId": "step-1", "type": "mock" }
    ]
  }
}
```

Parallel then join (same shape as `npm run test:e2e`):

```json
{
  "name": "sample-ab-then-c",
  "dagDefinition": {
    "name": "sample-ab-then-c",
    "tasks": [
      { "taskId": "A", "type": "mock" },
      { "taskId": "B", "type": "mock" },
      { "taskId": "C", "type": "mock", "dependsOn": ["A", "B"] }
    ]
  }
}
```

**Retry / DLQ sample** (requires failing worker — set `LOCAL_TASK_FAILURE_RATE=1` in `worker-service/.env` and restart worker):

```json
{
  "name": "sample-fail-then-dlq",
  "dagDefinition": {
    "name": "sample-fail-then-dlq",
    "tasks": [
      {
        "taskId": "flaky",
        "type": "mock",
        "retry": { "maxAttempts": 2, "delayMs": 100, "strategy": "fixed" }
      }
    ]
  }
}
```

With **`maxAttempts: 2`**: after 1st `task.failed`, `retry_count` becomes **1** and **1 < 2** → row back to **QUEUED** (retry `task.queued` after `delayMs`). After 2nd `task.failed`, `retry_count` is **2** and **2 < 2** is false → task **FAILED**, **`task.dlq`** published. Gateway logs: `kafka.task.failed.retry_scheduled` then `kafka.task.failed.terminal` / `kafka.dlq.published`.

---

## Retry and DLQ (step-by-step)

### Retry policy (code-aligned)

- Each `task.failed` increments `retry_count` then compares **`retry_count < maxAttempts`**.
- **`maxAttempts: 2`** → **one** requeue, then terminal failure + DLQ on the **second** failure (two `task.failed` Kafka events total).
- **`maxAttempts: 3`** → **two** requeues, terminal on the **third** failure.
- Default (no `retry` on task): **`maxAttempts: 1`** → **no** requeue; first failure → **FAILED** + DLQ immediately.

### 1) Configure worker to always fail tasks

Edit **`services/worker-service/.env`**:

```env
LOCAL_TASK_FAILURE_RATE=1
```

Restart **only** `worker-service` (leave gateway running so Prisma/Kafka consumers stay up).

### 2) Create and run a flaky workflow (fast path: `maxAttempts: 2`)

Use the JSON in **Retry / DLQ sample** above (`taskId: "flaky"`, `delayMs: 100`). Then **execute** and **poll** `GET .../executions/:id` until `execution.status` is **`FAILED`** (single-task workflow cannot complete).

### 3) What to assert in API responses

- **`task_executions[0].status`**: ends **`FAILED`**.
- **`task_executions[0].retryCount`**: equals **`maxAttempts`** at terminal (e.g. **2** when `maxAttempts: 2`).
- **`execution.status`**: **`FAILED`** for this single-task DAG.

### 4) Kafka / logs

- **Gateway logs**: `kafka.task.failed.retry_scheduled` (with `backoffMs`) then `task failed; retries exhausted` and DLQ publish.
- **Topic** (consume from host with Docker):

```bash
docker compose -f infrastructure/docker/docker-compose.yml exec redpanda rpk topic consume task.dlq -n 5 -o :end
```

(`-o :end` or your `rpk` version’s “start at end” flag — adjust if needed.)

### 5) Restore worker

Set **`LOCAL_TASK_FAILURE_RATE=0`** and restart the worker before normal E2E runs.

## cURL reference (bash)

Set base URL and capture **TOKEN** and IDs from responses.

### Signup

```bash
export BASE=http://127.0.0.1:3000
curl -sS -X POST "$BASE/auth/signup" \
  -H "Content-Type: application/json" \
  -d '{"email":"demo@example.com","password":"Minimum8chars!","name":"Demo"}'
```

### Login (if signup returns 409)

```bash
curl -sS -X POST "$BASE/auth/login" \
  -H "Content-Type: application/json" \
  -d '{"email":"demo@example.com","password":"Minimum8chars!"}'
```

Copy **`token`** from JSON → `export TOKEN='...jwt...'`.

### Create workflow

```bash
export TOKEN='<paste-jwt>'
curl -sS -X POST "$BASE/workflows" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "curl-sample",
    "dagDefinition": {
      "name": "curl-sample",
      "tasks": [
        {"taskId":"A","type":"mock"},
        {"taskId":"B","type":"mock"},
        {"taskId":"C","type":"mock","dependsOn":["A","B"]}
      ]
    }
  }'
```

Copy **`workflow.id`** → `export WF_ID='<uuid>'`.

### Execute workflow

```bash
export WF_ID='<workflow-uuid>'
curl -sS -X POST "$BASE/workflows/$WF_ID/execute" \
  -H "Authorization: Bearer $TOKEN" -D -
```

Copy **`execution.id`** from JSON → `export EX_ID='<uuid>'`.

### Inspect execution state (polling)

```bash
curl -sS "$BASE/workflows/$WF_ID/executions/$EX_ID" \
  -H "Authorization: Bearer $TOKEN" | jq .
```

Repeat until `execution.status` is **`COMPLETED`** or **`FAILED`**.

### Health (no auth)

```bash
curl -sS http://127.0.0.1:3000/health
curl -sS http://127.0.0.1:3000/health/ready
curl -sS http://127.0.0.1:3001/health
curl -sS http://127.0.0.1:3001/health/ready
curl -sS http://127.0.0.1:9090/health
curl -sS http://127.0.0.1:9090/health/ready
```

## Postman (equivalent)

1. **Environment**: `baseUrl` = `http://127.0.0.1:3000`, `token` = (empty until login).
2. **Signup** `POST {{baseUrl}}/auth/signup` Body raw JSON (same as curl).
3. **Login** `POST {{baseUrl}}/auth/login` — Tests tab: save `pm.environment.set("token", pm.response.json().token)`.
4. **Create workflow** `POST {{baseUrl}}/workflows` — Authorization **Bearer Token** `{{token}}`, Body JSON as above.
5. **Execute** `POST {{baseUrl}}/workflows/{{workflowId}}/execute` with Bearer token; save `execution.id` from response.
6. **Get execution** `GET {{baseUrl}}/workflows/{{workflowId}}/executions/{{executionId}}` with Bearer token.

## Kafka inspection (optional)

From repo root, with Compose running:

```bash
docker compose -f infrastructure/docker/docker-compose.yml exec redpanda \
  rpk topic list
```

Consume DLQ (name must match `KAFKA_TOPICS.TASK_DLQ` in code — typically **`task.dlq`**):

```bash
docker compose -f infrastructure/docker/docker-compose.yml exec redpanda \
  rpk topic consume task.dlq -n 3 -o end
```

## Windows PowerShell (Invoke-RestMethod)

```powershell
$BASE = "http://127.0.0.1:3000"
$r = Invoke-RestMethod -Method Post -Uri "$BASE/auth/signup" -ContentType "application/json" `
  -Body '{"email":"demo@example.com","password":"Minimum8chars!","name":"Demo"}'
$TOKEN = $r.token
Invoke-RestMethod -Uri "$BASE/workflows" -Headers @{ Authorization = "Bearer $TOKEN" } -Method Post -ContentType "application/json" `
  -Body '{"name":"ps-sample","dagDefinition":{"name":"ps","tasks":[{"taskId":"A","type":"mock"}]}}'
```

### PowerShell: retry + DLQ path (`LOCAL_TASK_FAILURE_RATE=1` on worker first)

```powershell
$BASE = "http://127.0.0.1:3000"
$email = "dlq-test-$(Get-Date -Format 'yyyyMMddHHmmss')@example.com"

# 1) Signup
$r = Invoke-RestMethod -Method Post -Uri "$BASE/auth/signup" -ContentType "application/json" `
  -Body (@{ email = $email; password = "Minimum8chars!"; name = "DLQ" } | ConvertTo-Json)
$TOKEN = $r.token

# 2) Workflow: single task, maxAttempts 2 => one requeue, then FAILED + task.dlq
$wfBody = @{
  name = "dlq-retry-demo"
  dagDefinition = @{
    name = "dlq-retry-demo"
    tasks = @(
      @{
        taskId = "flaky"
        type = "mock"
        retry = @{ maxAttempts = 2; delayMs = 100; strategy = "fixed" }
      }
    )
  }
} | ConvertTo-Json -Depth 6

$wf = Invoke-RestMethod -Uri "$BASE/workflows" -Headers @{ Authorization = "Bearer $TOKEN" } `
  -Method Post -ContentType "application/json; charset=utf-8" -Body $wfBody
$WF_ID = $wf.workflow.id

# 3) Execute
$ex = Invoke-RestMethod -Uri "$BASE/workflows/$WF_ID/execute" -Headers @{ Authorization = "Bearer $TOKEN" } -Method Post
$EX_ID = $ex.execution.id
Write-Host "workflowId=$WF_ID executionId=$EX_ID"

# 4) Poll until terminal (allow time for backoff + second failure)
do {
  Start-Sleep -Milliseconds 400
  $snap = Invoke-RestMethod -Uri "$BASE/workflows/$WF_ID/executions/$EX_ID" -Headers @{ Authorization = "Bearer $TOKEN" }
  $st = $snap.execution.status
  Write-Host "status=$st retryCount=$($snap.tasks[0].retryCount) taskStatus=$($snap.tasks[0].status)"
} while ($st -eq "RUNNING")

$snap.execution | ConvertTo-Json
$snap.tasks | ConvertTo-Json
# Expect: execution.status FAILED, tasks[0].status FAILED, tasks[0].retryCount 2
```

