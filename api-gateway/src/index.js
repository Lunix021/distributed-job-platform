require("dotenv").config({ path: require("path").resolve(__dirname, "../../.env") });
const express = require("express");
const helmet = require("helmet");
const cors = require("cors");
const { createProxyMiddleware } = require("http-proxy-middleware");
const Redis = require("ioredis");
const crypto = require("crypto");

const app = express();
const PORT = Number(process.env.GATEWAY_PORT || process.env.PORT || 4000);
const HOST = process.env.HOST || (process.env.NODE_ENV === "production" ? "0.0.0.0" : "127.0.0.1");
const JOB_SERVICE_URL = process.env.JOB_SERVICE_URL || "http://localhost:5000";
const WINDOW_SECONDS = Math.max(1, Number(process.env.RATE_LIMIT_WINDOW_SECONDS || 60));
const MAX_REQUESTS = Math.max(1, Number(process.env.RATE_LIMIT_MAX_REQUESTS || 100));
const redis = new Redis(process.env.REDIS_URL || "redis://localhost:6379", {
  maxRetriesPerRequest: 1,
  retryStrategy: (times) => Math.min(times * 250, 2000)
});

app.disable("x-powered-by");
app.use(helmet({ crossOriginResourcePolicy: { policy: "cross-origin" } }));
const origins = (process.env.CORS_ORIGIN || "http://localhost:5173,http://localhost:8080")
  .split(",").map((value) => value.trim()).filter(Boolean);
app.use(cors({ origin: origins.length ? origins : false }));
app.use((req, res, next) => {
  req.requestId = crypto.randomUUID();
  res.setHeader("x-request-id", req.requestId);
  next();
});

app.get("/health", async (_req, res) => {
  try {
    await redis.ping();
    res.json({ status: "ok", service: "api-gateway", redis: "ok" });
  } catch (_error) {
    res.status(503).json({ status: "degraded", service: "api-gateway", redis: "unavailable" });
  }
});

async function redisRateLimit(req, res, next) {
  try {
    const clientIp = (req.ip || req.socket.remoteAddress || "unknown").replace(/[^a-zA-Z0-9:._-]/g, "_");
    const key = `rate-limit:${clientIp}`;
    const count = await redis.eval(
      "local n = redis.call('INCR', KEYS[1]); if n == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]); end; return n",
      1, key, WINDOW_SECONDS
    );
    res.setHeader("x-ratelimit-limit", String(MAX_REQUESTS));
    res.setHeader("x-ratelimit-remaining", String(Math.max(0, MAX_REQUESTS - count)));
    if (count > MAX_REQUESTS) {
      return res.status(429).json({
        error: "Too many requests",
        requestId: req.requestId,
        retryAfterSeconds: await redis.ttl(key)
      });
    }
    next();
  } catch (error) {
    console.error(JSON.stringify({ level: "error", service: "api-gateway", requestId: req.requestId, message: "Rate limiter unavailable", error: error.message }));
    return res.status(503).json({ error: "Rate limiting service temporarily unavailable", requestId: req.requestId });
  }
}

app.use(["/api", "/admin"], redisRateLimit, createProxyMiddleware({
  target: JOB_SERVICE_URL,
  changeOrigin: true,
  ws: false,
  pathRewrite: { "^/api": "" },
  on: {
    proxyReq: (proxyReq, req) => {
      proxyReq.setHeader("x-request-id", req.requestId);
    },
    error: (error, req, res) => {
      console.error(JSON.stringify({ level: "error", service: "api-gateway", requestId: req.requestId, message: error.message }));
      if (!res.headersSent) res.status(502).json({ error: "Upstream service unavailable", requestId: req.requestId });
    }
  }
}));

app.use((req, res) => res.status(404).json({ error: "Route not found", requestId: req.requestId }));

const server = app.listen(PORT, HOST, () => console.log(`API Gateway listening on port ${PORT}`));
async function shutdown() {
  server.close();
  await redis.quit().catch(() => {});
  process.exit(0);
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
