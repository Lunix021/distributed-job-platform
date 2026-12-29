const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");

const base = process.env.API_URL || "http://localhost:4000/api";
const adminBase = process.env.ADMIN_URL || `${base}/admin`;
const adminKey = process.env.ADMIN_API_KEY;

async function waitForJob(id, headers) {
  const deadline = Date.now() + 45000;
  while (Date.now() < deadline) {
    const { job } = await request(`/jobs/${id}`, { headers });
    if (job.status === "failed") throw new Error(job.error_message);
    if (job.status === "completed") return job;
    await new Promise(resolve => setTimeout(resolve, 1000));
  }
  throw new Error(`Job ${id} did not complete before the deadline`);
}

async function request(path, options = {}) {
  const isFormData = options.body instanceof FormData;
  const headers = {
    ...(!isFormData && options.body ? { "content-type": "application/json" } : {}),
    ...(options.headers || {})
  };

  const url = path.startsWith("http") ? path : `${base}${path}`;
  const response = await fetch(url, {
    ...options,
    headers,
    body: isFormData ? options.body : (options.body ? JSON.stringify(options.body) : undefined)
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(`${options.method || "GET"} ${path} -> ${response.status}: ${JSON.stringify(data)}`);
  return data;
}

(async () => {
  console.log("=== TaskFlow Production Smoke Test ===");
  console.log(`Target API Gateway: ${base}`);

  // 1. Register Account
  const email = `smoke-${Date.now()}@example.com`;
  const auth = await request("/auth/register", {
    method: "POST",
    body: { name: "Smoke Tester", email, password: randomUUID() }
  });
  console.log("✔ PASS User Registration:", auth.user.email);

  const headers = { authorization: `Bearer ${auth.token}` };

  // 2. Client Profile Verification
  const profile = await request("/auth/me", { headers });
  console.log("✔ PASS User Profile Verification:", profile.user.id);

  const png = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAABQAAAAKCAIAAAA7N+mxAAAACXBIWXMAAAPoAAAD6AG1e1JrAAAAGElEQVQokWP4z8BANmIY1cwwGmAM+IMAADFExzm9/RmvAAAAAElFTkSuQmCC", "base64");
  const form = new FormData();
  form.append("file", new Blob([png], { type: "image/png" }), "input.png");
  const { fileKey } = await request("/files/upload", { method: "POST", headers, body: form });

  // 3. Create Real Task with Idempotency Key
  const idempotencyKey = `smoke-key-${Date.now()}`;
  const created = await request("/jobs", {
    method: "POST",
    headers: { ...headers, "idempotency-key": idempotencyKey },
    body: {
      type: "image_processing",
      priority: "high",
      payload: { imageKey: fileKey, operation: "resize", width: 400, height: 300 }
    }
  });
  const id = created.job.id;
  console.log("✔ PASS Job Submission (Transactional Outbox):", id, `(status: ${created.job.status})`);

  // 4. Test Ingress Idempotency Replay
  const replay = await request("/jobs", {
    method: "POST",
    headers: { ...headers, "idempotency-key": idempotencyKey },
    body: {
      type: "image_processing",
      priority: "high",
      payload: { imageKey: fileKey, operation: "resize", width: 400, height: 300 }
    }
  });
  if (replay.job.id !== id) throw new Error("Idempotency replay failed to match original job ID");
  console.log("✔ PASS Client Idempotency Replay matched:", replay.job.id);

  // 5. Job Details Inspection
  const detail = await request(`/jobs/${id}`, { headers });
  console.log("✔ PASS Job Inspection:", detail.job.id);

  // 6. Job List & Stats
  const list = await request("/jobs", { headers });
  const stats = await request("/jobs/stats", { headers });
  console.log("✔ PASS Queue Listing:", list.total, "total job(s)");
  console.log("✔ PASS Queue Stats:", JSON.stringify(stats.stats));

  // Wait for the worker and inspect the actual output.
  const finished = await waitForJob(id, headers);
  assert.deepEqual(finished.result.outputDimensions, { width: 400, height: 300 });
  assert.deepEqual(finished.result.originalDimensions, { width: 20, height: 10 });
  const fileUrl = `${base}/files/download?key=${encodeURIComponent(finished.result.outputKey)}`;
  const file = await fetch(fileUrl, { headers });
  assert.ok(file.ok && (await file.arrayBuffer()).byteLength > 0);
  assert.equal((await fetch(fileUrl)).status, 401);
  console.log("PASS Uploaded image transformed and downloaded by its owner");

  const other = await request("/auth/register", {
    method: "POST",
    body: { name: "Second Smoke Tester", email: `other-${email}`, password: randomUUID() }
  });
  const otherHeaders = { authorization: `Bearer ${other.token}` };
  assert.equal((await fetch(fileUrl, { headers: otherHeaders })).status, 404);
  await assert.rejects(request("/jobs", {
    method: "POST",
    headers: otherHeaders,
    body: { type: "image_processing", payload: { imageKey: fileKey, operation: "compress" } }
  }), /404/);

  const today = new Date().toISOString().slice(0, 10);
  async function report(authHeaders) {
    const { job } = await request("/jobs", {
      method: "POST",
      headers: authHeaders,
      body: { type: "report_generation", payload: { reportType: "daily", from: today, to: today } }
    });
    return waitForJob(job.id, authHeaders);
  }
  const otherReport = await report(otherHeaders);
  const ownReport = await report(headers);
  const reportUrl = `${base}/files/download?key=${encodeURIComponent(ownReport.result.reportKey)}`;
  assert.equal((await fetch(reportUrl, { headers: otherHeaders })).status, 404);
  const response = await fetch(reportUrl, { headers });
  assert.equal(response.status, 200);
  const csv = await response.text();
  assert.ok(csv.includes(id));
  assert.ok(!csv.includes(otherReport.id));
  console.log("PASS CSV generated from the requesting account's job records");
  console.log("PASS File and input ownership checks");

  if (adminKey) {
    await request(`${adminBase}/reliability/health`, { headers: { "x-admin-key": adminKey } });
    console.log("PASS Admin reliability telemetry");
  }

  console.log("Smoke test passed");
})().catch((error) => {
  console.error("SMOKE TEST FAILED:", error.message);
  process.exitCode = 1;
});
