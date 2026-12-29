# TaskFlow · Background jobs with live progress and recovery

Imagine you run an online shop and need a square version of a product photo. Upload it, choose the size and TaskFlow gives you a **job ID**. Think of it as a pickup number. You can close the tab while a separate program called a *worker* resizes the photo. Later, open the dashboard to check the status and download the finished image.

TaskFlow is a **distributed job queue**. One service accepts requests, a queue keeps track of what should run next, and workers do the work. That lets the website keep responding while slower tasks run in the background.

## What makes TaskFlow different?

Moving work to the background is only the first step. TaskFlow also tracks what happens **between accepting a request and delivering a result**. It pairs a permanent job record in PostgreSQL with a fast work queue in Redis.

| What could go wrong? | How TaskFlow handles it |
| --- | --- |
| Your connection drops after you click Submit. Did it go through? | An app can resend the same request with the same unique key and get the original job ID back. |
| The service stops after saving the job but before sending it to the queue. | It saves a reminder to queue the job alongside the job itself. The dispatcher can pick up that reminder after restart. |
| A worker stops halfway through a resize. | Workers regularly check in. If a check-in expires, the system can recover the job and prevent the old worker from overwriting a newer result. |
| A task keeps failing. | An operator can see whether the job failed to reach the queue or failed while running, then retry the right step. |

**Try it yourself** · Follow the [Docker quickstart](#quickstart-with-docker-compose), submit a resize, then close and reopen the dashboard. Find the job by ID and compare the downloaded image dimensions with the size you requested.

## What can you run?

| Real-world use | What you submit | What you get |
| --- | --- | --- |
| Prepare a product photo for a storefront | An image and target dimensions, or a WebP quality setting | A resized or compressed file with measured dimensions and byte size |
| Send a background notification | An approved recipient, subject and message | The SMTP server’s acceptance result and message ID |
| Review processing activity | A report type and a UTC date range | A CSV of up to 500 of your most recent matching jobs, plus counts and average measured runtime |

A report is generated once per submission. SMTP acceptance confirms that the mail server took the message. Final inbox delivery depends on the provider.

## Architecture and tech stack

```mermaid
flowchart LR
    UI["React dashboard"] --> N["Nginx"]
    N --> G["Express gateway"]
    G --> API["Job service"]
    G -->|Rate limits| R[("Redis")]
    API -->|Jobs and outbox| DB[("PostgreSQL")]
    API -->|BullMQ dispatcher| R
    R -->|Job ID| W["Node.js worker"]
    W -->|Claim and record result| DB
    W -->|Status events| R
    R -->|Pub/Sub| API
    API -->|Live updates via SSE| UI
    W --> F[("Shared files")]
    API --> F
    W --> SMTP["SMTP server"]
```

| Component | What it does |
| --- | --- |
| React, Vite and Nginx | Build and serve the dashboard, forward API requests and display live job status. |
| Node.js and Express | Run the gateway and job API. Zod validates payloads, bcryptjs hashes passwords and JWTs identify accounts. |
| PostgreSQL and pg | Store users, job payloads, results, execution leases and outbox events. |
| Redis, ioredis and BullMQ | Coordinate queued work, priority, delayed retries, gateway counters and live notifications. |
| Multer, Sharp and Nodemailer | Receive uploads, transform images and submit mail over TLS. |
| Docker Compose | Start six services and share files between the job service and worker. |

## Follow an image job through the code

1. [The upload route](job-service/src/fileRoutes.js) checks the image and returns an account-specific file key. Uploads are limited to 15 MB and 25 megapixels.
2. [The job API](job-service/src/routes.js) saves the job and a pending dispatch event in the same PostgreSQL transaction. A crash after commit leaves a record of the work still to be queued.
3. [The dispatcher](job-service/src/outbox/dispatcher.js) claims pending events and [adds the job ID to BullMQ](job-service/src/enqueueJob.js). Image bytes stay in shared storage.
4. [The worker](worker/src/processor.js) claims the queued row, transforms the source with Sharp and measures the output. A resize uses a centered crop to fill the target dimensions.
5. Redis Pub/Sub carries status events to the job service. [The browser](frontend/src/api.js) receives them over an authenticated Server-Sent Events stream and refreshes the dashboard. File downloads check ownership.

## Retries and recovery

- **Repeated requests.** Reuse an `Idempotency-Key` for retries of the same submission. A matching request returns the existing job. Different content under the same key returns HTTP 409.
- **Execution failures.** BullMQ normally allows three attempts with exponential backoff. A worker handles up to five jobs concurrently by default.
- **Worker crashes.** A worker renews a 60-second lease every 20 seconds by default. A unique token prevents a stale attempt from recording a newer attempt’s result. [The reconciler](job-service/src/services/reconciler.js) checks expired leases and missing queue entries.
- **External effects.** If a worker crashes after SMTP acceptance and before saving the result, a retry can send another message. Account for this when choosing notification workflows.
- **Operator recovery.** The admin console distinguishes failed execution from exhausted dispatch attempts. It supports retrying failed jobs and replaying dead outbox events.

## Quickstart with Docker Compose

Use Docker Compose with support for `additional_contexts` to include the shared storage module in both backend images.

1. Clone or navigate to the repository:
   ```bash
   cd distributed-job-platform
   ```

2. Copy `.env.example` to `.env` and set independent random values for `JWT_SECRET`, `ADMIN_API_KEY` and `DB_PASSWORD`. Generate each value separately with `node -p "require('node:crypto').randomBytes(48).toString('hex')"`. If you reuse a PostgreSQL volume, update the database role password before changing `DB_PASSWORD`.
   ```bash
   cp .env.example .env
   ```

3. Start all services:
   ```bash
   docker compose up --build
   ```

4. Open the web dashboard in your browser:
   - **Frontend Dashboard**: `http://localhost:8080`
   - **API Gateway**: `http://localhost:4000`
   - Compose binds HTTP entry points to loopback and keeps PostgreSQL, Redis, and the job service on the Docker network.

Configure `SMTP_HOST`, `SMTP_PORT`, `SMTP_FROM`, any SMTP credentials, and `SMTP_ALLOWED_RECIPIENTS` for email jobs. Use `SMTP_SECURE=true` for implicit TLS or leave it false for mandatory STARTTLS.

Existing reports generated before per-account filtering must be regenerated. Re-upload assets created before uploads were associated with account IDs.

---

## Local Development (Without Docker)

### Prerequisites
- Node.js 24 LTS
- PostgreSQL 16+ running locally
- Redis 7+ running locally

### Setup Steps
1. In the repository root, copy `.env.example` to `.env` and verify your local database and Redis credentials:
   ```env
   DB_HOST=localhost
   DB_PORT=5432
   REDIS_URL=redis://localhost:6379
   ```

2. Apply `db/init.sql` to the configured PostgreSQL database. The job service applies the reliability migration at startup. Start the services in separate terminal windows:
   ```bash
   # Terminal 1: Job Service
   cd job-service && npm ci && npm run dev

   # Terminal 2: Worker Pool
   cd worker && npm ci && npm run dev

   # Terminal 3: API Gateway
   cd api-gateway && npm ci && npm run dev

   # Terminal 4: Frontend Dashboard
   cd frontend && npm ci && npm run dev
   ```

3. Open `http://localhost:5173` for the Vite development server.

---

## Automated Test Suites

Install the job-service and worker dependencies. Initialize a disposable PostgreSQL database using `db/init.sql` and set `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, and `DB_NAME` in your shell. Then run `npm test`. The suite exercises real PostgreSQL transactions, image processing and CSV output. Queue and SMTP interfaces are simulated in the suite.

Against a running Compose stack, `npm run smoke` exercises API submission, queue dispatch, worker completion, and an authenticated file download. Set `ADMIN_API_KEY` in your shell to include the admin health check.

---

## API Reference

### Public & Authenticated Endpoints (`/api`)

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/auth/register` | Register new account (rate-limited brute-force protection). |
| `POST` | `/api/auth/login` | Authenticate and retrieve JWT token. |
| `GET` | `/api/auth/me` | Fetch authenticated user profile. |
| `POST` | `/api/jobs` | Enqueue a job (`Idempotency-Key` header supported). |
| `GET` | `/api/jobs` | List jobs (filterable by status, paginated). |
| `GET` | `/api/jobs/:id` | Fetch job details and execution results. |
| `PATCH` | `/api/jobs/:id/cancel` | Safely cancel a queued job before worker claim. |
| `GET` | `/api/jobs/stats` | Status counts summary for current user. |
| `GET` | `/api/jobs/stream` | Server-Sent Events (SSE) live job update stream. |
| `POST` | `/api/files/upload` | Multipart file upload (max 15MB, PNG/JPEG/WebP/GIF). |
| `GET` | `/api/files/view?key=...` | Render processed image inline in browser. |
| `GET` | `/api/files/download?key=...` | Download output artifact (processed image or CSV). |

### Operations & Reliability Endpoints (`/api/admin` via `x-admin-key`)

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/api/admin/reliability/health` | Live telemetry (outbox depth, dead letters, active leases, Redis state). |
| `GET` | `/api/admin/outbox/dead` | List dead-lettered events with diagnostic error messages. |
| `POST` | `/api/admin/outbox/:id/replay` | Reset a dead-letter event for immediate dispatch. |
| `GET` | `/api/admin/jobs/failed` | Inspect failed jobs with error stacks. |
| `POST` | `/api/admin/jobs/:id/retry` | Reset failed job to `queued` and insert outbox event. |
| `POST` | `/api/admin/jobs/:id/re-enqueue` | Re-enqueue a stranded queued job into BullMQ. |
