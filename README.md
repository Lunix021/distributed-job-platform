# Distributed Job Processing Platform (TaskFlow)

A distributed job processing platform with persistent job state, retries, and downloadable job outputs.

Built with **Node.js, Express, PostgreSQL 16, Redis 7, BullMQ, Sharp, Nodemailer, and React**.

---

## 🌟 Core Features & Highlights

- **Real Task Execution Engine**:
  - **Image Processing**: Fast image transformations (resizing, format conversion, and WebP compression) powered by `sharp`, saving processed assets to durable shared storage.
  - **Email Dispatching**: Text messages sent via authenticated or private SMTP with TLS. The worker records SMTP acceptance.
  - **CSV Analytics Reporting**: Queries up to 500 job records for the requesting account in the selected UTC date range and exports them with measured run times.
- **Durable File Storage API**:
  - `POST /api/files/upload`: Secure multipart file uploads with size caps, MIME type validation, and UUID-based randomized filenames.
  - `GET /api/files/view`: Authenticated inline image preview for the file owner.
  - `GET /api/files/download`: Authenticated attachment downloads for the job owner.
- **Real-Time Live Streaming (SSE)**:
  - `GET /api/jobs/stream`: Server-Sent Events stream backed by Redis Pub/Sub, delivering job status updates to connected dashboards.
- **Reliability & Fault-Tolerance Engine**:
  - **Transactional Outbox**: Atomic CTE `FOR UPDATE SKIP LOCKED` claim-and-lease batching. The reconciler recovers work when the queue and database diverge.
  - **Ingress Idempotency**: Deterministic SHA-256 fingerprinting using canonical JSON key sorting. Identical retries return HTTP 200 `Idempotency-Replay: true`; conflicting payloads trigger HTTP 409.
  - **Worker Leases & Fencing Tokens**: Atomic claims with unique execution tokens and 60-second leases. Stale or zombie workers cannot overwrite newer job outcomes.
  - **Heartbeats & `AbortController`**: Periodic 20-second lease renewals. If a lease expires or a network partition occurs, the worker signals cancellation and checks ownership before recording completion.
  - **Background Queue Reconciler**: Sweeps expired leases back to `queued` and re-enqueues jobs missing from BullMQ after Redis data loss or restarts.
  - **Dead-Letter Queue & Admin Console**: Timing-safe authenticated dashboard for inspecting dead events, replaying poison pills, and retrying failed jobs.
- **Security Hardening**:
  - Helmet with custom Content Security Policy and Cross-Origin Resource Policy.
  - Redis-backed API Gateway rate limiting + strict brute-force protection on authentication routes.
  - Strict path traversal guards preventing directory escaping on all file operations.

---

## Architecture Diagram

```text
Browser (React 18 + Vite)
    |
    v (HTTP / SSE / Multipart)
API Gateway :4000  -- IP Rate Limiting, Request Correlation IDs, Reverse Proxy
    |
    +------------------------------------------+
    |                                          |
    v                                          v
Job Service :5000                          Storage Volume
  - JWT Auth & Rate Limiting                 - storage/uploads
  - Idempotency & Canonical Hashing          - storage/processed
  - Transactional Outbox Dispatcher          - storage/reports
  - Background Queue Reconciler
  - File Upload & Download Routes
  - Server-Sent Events (SSE) Stream
    |                         |
    v                         v
PostgreSQL 16               Redis 7 / BullMQ
(Authority & Outbox)       (Scheduler & Pub/Sub)
    ^                         |
    |                         v
    +--------------------- Worker Pool
                             - Atomic Claims & Fencing Tokens
                             - Heartbeat Leases & AbortController
                             - Sharp Image Engine
                             - Nodemailer Dispatcher
                             - CSV Analytics Generator
```

---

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
| `POST` | `/api/files/upload` | Multipart file upload (max 15MB, PNG/JPEG/WebP). |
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

---

## Production Security Notes

1. **Deterministic Fingerprints**: All request bodies are canonicalized before hashing to ensure that JSON key order variations do not bypass idempotency.
2. **Zero-Trust File Operations**: Storage resolution uses `storage.resolveSafe()` which strictly verifies that the normalized path remains enclosed within the configured `STORAGE_DIR`.
3. **Database Leases**: The database is the single authority of state; Redis and BullMQ act as low-latency schedulers. Even if BullMQ drops jobs or crashes, the reconciler restores consistency automatically.
4. **Fencing Tokens**: Every execution attempt receives a fresh UUID token. Database completion queries enforce `execution_token = $token`, preventing stale worker updates from overwriting newer execution cycles.
