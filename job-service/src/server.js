require("dotenv").config({ path: require("path").resolve(__dirname, "../../.env") });
const express = require("express");
const helmet = require("helmet");
const crypto = require("crypto");
const pool = require("./db");
const { connection, jobQueue } = require("./queue");
const routes = require("./routes");
const adminRoutes = require("./adminRoutes");
const fileRoutes = require("./fileRoutes");
const storage = require("../../shared/storage");
const sharp = require("sharp");
const OutboxDispatcher = require("./outbox/dispatcher");
const BackgroundReconciler = require("./services/reconciler");
const { runMigrations } = require("./migrate");

const app = express();
const PORT = Number(process.env.PORT || 5000);
const HOST = process.env.HOST || (process.env.NODE_ENV === "production" ? "0.0.0.0" : "127.0.0.1");

// Attach shared pool and queue for routes and admin controllers
app.locals.pool = pool;
app.locals.jobQueue = jobQueue;

app.disable("x-powered-by");
app.use(helmet({ crossOriginResourcePolicy: { policy: "cross-origin" } }));
app.use(express.json({ limit: "100kb", strict: true }));
app.use((req, res, next) => {
  req.requestId = req.get("x-request-id") || crypto.randomUUID();
  res.setHeader("x-request-id", req.requestId);
  next();
});
app.use((req, _res, next) => {
  console.log(JSON.stringify({
    level: "info",
    service: "job-service",
    requestId: req.requestId,
    method: req.method,
    path: req.path
  }));
  next();
});

// Mount admin, file storage, and standard API routes
app.use("/admin", adminRoutes);
app.use("/files", fileRoutes);
app.use("/", routes);

app.use((req, res) => res.status(404).json({ error: "Route not found", requestId: req.requestId }));

app.use((error, req, res, _next) => {
  console.error(JSON.stringify({
    level: "error",
    service: "job-service",
    requestId: req.requestId,
    message: error.message,
    code: error.code
  }));
  if (res.headersSent) return _next(error);
  if (error.status === 413) return res.status(413).json({ error: "Request body too large", requestId: req.requestId });
  if (error instanceof SyntaxError && "body" in error) {
    return res.status(400).json({ error: "Malformed JSON body", requestId: req.requestId });
  }
  res.status(500).json({ error: "Internal server error", requestId: req.requestId });
});

let dispatcher = null;
let reconciler = null;

async function start() {
  if (!process.env.JWT_SECRET || process.env.JWT_SECRET.length < 32 || /^replace[-_]this/i.test(process.env.JWT_SECRET)) {
    throw new Error("Set JWT_SECRET to a random string of at least 32 characters in your environment");
  }

  if (process.env.NODE_ENV === "production") {
    if (!process.env.ADMIN_API_KEY || process.env.ADMIN_API_KEY.length < 32 ||
        process.env.ADMIN_API_KEY.startsWith("admin_secret_key_taskflow_") ||
        process.env.ADMIN_API_KEY === process.env.JWT_SECRET) {
      throw new Error("Set a separate random ADMIN_API_KEY of at least 32 characters");
    }
    if (!process.env.DB_PASSWORD || process.env.DB_PASSWORD === "change_this_db_password") {
      throw new Error("Set a unique database password");
    }
  }

  // Health probe dependencies
  await pool.query("SELECT 1");
  await connection.ping();

  // Execute safe preflight schema migration
  await runMigrations(pool);

  // Initialize storage and seed demo assets
  storage.ensureDirs();
  await storage.ensureDemoImage(sharp).catch((err) => {
    console.warn("Could not seed demo image asset:", err.message);
  });

  // Initialize and launch background reliability engines
  dispatcher = new OutboxDispatcher(pool, jobQueue);
  reconciler = new BackgroundReconciler(pool, jobQueue);

  dispatcher.start();
  reconciler.start();

  const server = app.listen(PORT, HOST, () => console.log(`Job service listening on port ${PORT}`));

  let isShuttingDown = false;
  async function shutdown() {
    if (isShuttingDown) return;
    isShuttingDown = true;
    console.log(JSON.stringify({ level: "info", service: "job-service", message: "Graceful shutdown initiated" }));

    // Stop accepting new connections
    server.close();

    // Stop background engines gracefully
    if (dispatcher) await dispatcher.stop().catch(() => {});
    if (reconciler) await reconciler.stop().catch(() => {});

    // Close queue and persistence pools
    await jobQueue.close().catch(() => {});
    await connection.quit().catch(() => {});
    await pool.end().catch(() => {});

    console.log(JSON.stringify({ level: "info", service: "job-service", message: "Graceful shutdown complete" }));
    process.exit(0);
  }

  process.on("SIGTERM", shutdown);
  process.on("SIGINT", shutdown);
}

start().catch((error) => {
  console.error("Failed to start job service:", error.message);
  process.exit(1);
});
