import { useCallback, useEffect, useMemo, useState } from "react";
import {
  Activity, ArrowDownToLine, ArrowUpRight, Ban, CheckCircle2, CircleAlert,
  Clock3, Cpu, Download, ExternalLink, FileText, Image as ImageIcon,
  Layers3, LogOut, Mail, Plus, RefreshCw, RotateCcw, ShieldAlert, ShieldCheck,
  UploadCloud, Zap
} from "lucide-react";
import {
  api, adminApi, uploadFile, clearToken, subscribeToJobs, fetchArtifact, hasToken, saveToken
} from "./api";

const starterPayloads = {
  image_processing: { imageKey: "uploads/demo.png", operation: "resize", width: 800, height: 600 },
  email: { to: "demo@example.com", subject: "Hello from TaskFlow", message: "This is a real TaskFlow background email." },
  report_generation: {
    reportType: "weekly",
    from: new Date(Date.now() - 30 * 86400000).toISOString().split("T")[0],
    to: new Date().toISOString().split("T")[0]
  }
};

const statusLabels = {
  queued: "Queued", running: "Running", completed: "Completed",
  failed: "Failed", cancelled: "Cancelled"
};

function prettyDate(value) {
  if (!value) return "—";
  return new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" }).format(new Date(value));
}

function formatBytes(bytes) {
  if (!bytes) return "0 B";
  const k = 1024;
  const sizes = ["B", "KB", "MB", "GB"];
  const i = Math.floor(Math.log(bytes) / Math.log(k));
  return `${(bytes / Math.pow(k, i)).toFixed(1)} ${sizes[i]}`;
}

function AuthScreen({ onAuth }) {
  const [mode, setMode] = useState("login");
  const [name, setName] = useState("");
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

  async function submit(event) {
    event.preventDefault();
    setBusy(true);
    setError("");
    try {
      const result = await api(`/auth/${mode === "login" ? "login" : "register"}`, {
        method: "POST",
        body: mode === "register" ? { name, email, password } : { email, password }
      });
      saveToken(result.token);
      onAuth(result.user);
    } catch (err) {
      setError(err.message);
    } finally {
      setBusy(false);
    }
  }

  return (
    <main className="auth-shell">
      <section className="auth-art">
        <div className="brand"><span className="brand-icon"><Layers3 size={20} /></span> TaskFlow <span className="brand-tag">ENTERPRISE</span></div>
        <div className="auth-copy">
          <div className="eyebrow"><span className="pulse-dot" /> FAULT-TOLERANT ARCHITECTURE</div>
          <h1>Distributed work.<br /><span>Engineered for reliability.</span></h1>
          <p>Transactional outbox, fencing tokens, heartbeat leases, automated queue reconciliation, and real-time execution.</p>
          <div className="mini-architecture">
            <div><ArrowUpRight size={16} /><b>API Gateway</b><small>Rate limiting & proxy</small></div>
            <span className="arch-line" />
            <div><ShieldCheck size={16} /><b>Transactional Outbox</b><small>Durable persistence</small></div>
            <span className="arch-line" />
            <div><Cpu size={16} /><b>Fenced Workers</b><small>Real task execution</small></div>
          </div>
        </div>
        <div className="auth-foot"><span>POSTGRESQL 16</span><span>REDIS 7 + BULLMQ</span><span>SHARP & NODEMAILER</span></div>
      </section>
      <section className="auth-form-wrap">
        <form className="auth-card" onSubmit={submit}>
          <div className="auth-card-top"><span className="tiny-label">WORKSPACE AUTH</span><span className="secure-label"><ShieldCheck size={14} /> Fenced Sessions</span></div>
          <h2>{mode === "login" ? "Sign in" : "Create account"}</h2>
          <p className="muted">{mode === "login" ? "Enter your credentials to access your job processing queue." : "Sign up to execute high-throughput background workloads."}</p>
          {mode === "register" && <label>Full name<input value={name} onChange={e => setName(e.target.value)} autoComplete="name" required maxLength={100} placeholder="Your name" /></label>}
          <label>Email address<input type="email" value={email} onChange={e => setEmail(e.target.value)} autoComplete="email" required maxLength={254} placeholder="developer@company.com" /></label>
          <label>Password<input type="password" value={password} onChange={e => setPassword(e.target.value)} autoComplete={mode === "login" ? "current-password" : "new-password"} minLength={8} required placeholder="At least 8 characters" /></label>
          {error && <div className="inline-error"><CircleAlert size={16} /> {error}</div>}
          <button className="primary-btn full-btn" disabled={busy}>{busy ? "Verifying…" : mode === "login" ? "Sign in" : "Create account"} <ArrowUpRight size={17} /></button>
          <div className="auth-switch">{mode === "login" ? "Don't have an account?" : "Already have an account?"} <button type="button" onClick={() => { setMode(mode === "login" ? "register" : "login"); setError(""); }}>{mode === "login" ? "Create one" : "Sign in"}</button></div>
          <div className="auth-note"><ShieldCheck size={15} /> All executions are fenced with unique cryptographic tokens and strict idempotency.</div>
        </form>
      </section>
    </main>
  );
}

function CreateJobModal({ onClose, onCreated }) {
  const [type, setType] = useState("image_processing");
  const [priority, setPriority] = useState("medium");
  const [mode, setMode] = useState("guided"); // "guided" or "raw"
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

  // Guided form states:
  // Image
  const [imgOperation, setImgOperation] = useState("resize");
  const [imgWidth, setImgWidth] = useState(800);
  const [imgHeight, setImgHeight] = useState(600);
  const [imgQuality, setImgQuality] = useState(80);
  const [selectedFile, setSelectedFile] = useState(null);
  const [filePreview, setFilePreview] = useState(null);

  // Email
  const [emailTo, setEmailTo] = useState("recipient@example.com");
  const [emailSubject, setEmailSubject] = useState("TaskFlow Job Update");
  const [emailMessage, setEmailMessage] = useState("Hello! Your background job has completed successfully.");

  // Report
  const [reportType, setReportType] = useState("weekly");
  const [reportFrom, setReportFrom] = useState(new Date(Date.now() - 30 * 86400000).toISOString().split("T")[0]);
  const [reportTo, setReportTo] = useState(new Date().toISOString().split("T")[0]);

  // Raw JSON mode
  const [payloadText, setPayloadText] = useState(JSON.stringify(starterPayloads.image_processing, null, 2));

  function handleFileSelect(e) {
    const file = e.target.files?.[0];
    if (!file) return;
    setSelectedFile(file);
  }

  useEffect(() => {
    if (!selectedFile) return;
    const url = URL.createObjectURL(selectedFile);
    setFilePreview(url);
    return () => URL.revokeObjectURL(url);
  }, [selectedFile]);

  function changeType(val) {
    setType(val);
    setPayloadText(JSON.stringify(starterPayloads[val], null, 2));
  }

  async function submit(event) {
    event.preventDefault();
    setError("");
    setBusy(true);

    try {
      let finalPayload;

      if (mode === "raw") {
        try {
          finalPayload = JSON.parse(payloadText);
        } catch {
          throw new Error("Invalid JSON format in payload text");
        }
      } else {
        if (type === "image_processing") {
          let imageKey = "uploads/demo.png";
          if (selectedFile) {
            const uploadRes = await uploadFile(selectedFile);
            imageKey = uploadRes.fileKey;
          }
          finalPayload = imgOperation === "resize"
            ? { imageKey, operation: "resize", width: Number(imgWidth), height: Number(imgHeight) }
            : { imageKey, operation: "compress", quality: Number(imgQuality) };
        } else if (type === "email") {
          finalPayload = { to: emailTo, subject: emailSubject, message: emailMessage };
        } else if (type === "report_generation") {
          finalPayload = { reportType, from: reportFrom, to: reportTo };
        }
      }

      await api("/jobs", {
        method: "POST",
        headers: { "Idempotency-Key": crypto.randomUUID() },
        body: { type, priority, payload: finalPayload }
      });

      onCreated();
      onClose();
    } catch (err) {
      const detail = err.details?.map(d => `${d.path || "payload"}: ${d.message}`).join(" · ");
      setError(detail ? `${err.message}: ${detail}` : err.message);
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="modal-backdrop" onMouseDown={e => { if (e.target === e.currentTarget) onClose(); }}>
      <form className="modal-card" onSubmit={submit}>
        <div className="modal-heading">
          <div><span className="tiny-label">NEW TASK</span><h2>Queue a background job</h2></div>
          <button type="button" className="icon-btn" onClick={onClose}>×</button>
        </div>
        <p className="muted">The job is written to PostgreSQL and the Transactional Outbox in one atomic transaction, then claimed by a worker.</p>

        <div className="form-row">
          <label>Job type
            <select value={type} onChange={e => changeType(e.target.value)}>
              <option value="image_processing">Image Processing (Sharp)</option>
              <option value="email">Email Notification (Nodemailer)</option>
              <option value="report_generation">CSV Analytics Report</option>
            </select>
          </label>
          <label>Priority
            <select value={priority} onChange={e => setPriority(e.target.value)}>
              <option value="low">Low Priority</option>
              <option value="medium">Medium Priority</option>
              <option value="high">High Priority</option>
            </select>
          </label>
        </div>

        <div className="mode-toggle-bar">
          <button type="button" className={`mode-btn ${mode === "guided" ? "active" : ""}`} onClick={() => setMode("guided")}>Interactive Builder</button>
          <button type="button" className={`mode-btn ${mode === "raw" ? "active" : ""}`} onClick={() => setMode("raw")}>Raw JSON Editor</button>
        </div>

        {mode === "raw" ? (
          <label>Payload <span className="label-hint">JSON schema matching job type</span>
            <textarea className="code-input" value={payloadText} onChange={e => setPayloadText(e.target.value)} spellCheck="false" rows={8} />
          </label>
        ) : (
          <div className="guided-builder">
            {type === "image_processing" && (
              <>
                <div className="upload-dropzone">
                  <input type="file" id="job-img-file" accept="image/*" onChange={handleFileSelect} style={{ display: "none" }} />
                  <label htmlFor="job-img-file" className="dropzone-label">
                    <UploadCloud size={28} />
                    <b>{selectedFile ? selectedFile.name : "Choose an image file to upload"}</b>
                    <small>{selectedFile ? `${formatBytes(selectedFile.size)} · Click to change` : "PNG, JPG, or WebP up to 15MB (or leave empty to use default demo banner)"}</small>
                  </label>
                  {filePreview && (
                    <div className="preview-wrap">
                      <img src={filePreview} alt="Preview" className="img-thumbnail-preview" />
                    </div>
                  )}
                </div>

                <div className="form-row">
                  <label>Operation
                    <select value={imgOperation} onChange={e => setImgOperation(e.target.value)}>
                      <option value="resize">Resize Dimensions</option>
                      <option value="compress">Convert & Compress (WebP)</option>
                    </select>
                  </label>
                  {imgOperation === "resize" ? (
                    <div className="form-row" style={{ margin: 0 }}>
                      <label>Width (px)<input type="number" min={50} max={4000} value={imgWidth} onChange={e => setImgWidth(e.target.value)} required /></label>
                      <label>Height (px)<input type="number" min={50} max={4000} value={imgHeight} onChange={e => setImgHeight(e.target.value)} required /></label>
                    </div>
                  ) : (
                    <label>Quality (1-100)<input type="number" min={10} max={100} value={imgQuality} onChange={e => setImgQuality(e.target.value)} required /></label>
                  )}
                </div>
              </>
            )}

            {type === "email" && (
              <>
                <label>Recipient email<input type="email" value={emailTo} onChange={e => setEmailTo(e.target.value)} required placeholder="user@example.com" /></label>
                <label>Email subject<input value={emailSubject} onChange={e => setEmailSubject(e.target.value)} required placeholder="Subject line" /></label>
                <label>Message body<textarea className="text-area-input" value={emailMessage} onChange={e => setEmailMessage(e.target.value)} rows={4} required /></label>
              </>
            )}

            {type === "report_generation" && (
              <>
                <label>Report Interval
                  <select value={reportType} onChange={e => setReportType(e.target.value)}>
                    <option value="weekly">Weekly Rollup</option>
                    <option value="daily">Daily Snapshot</option>
                    <option value="monthly">Monthly Aggregate</option>
                  </select>
                </label>
                <div className="form-row">
                  <label>From Date<input type="date" value={reportFrom} onChange={e => setReportFrom(e.target.value)} required /></label>
                  <label>To Date<input type="date" value={reportTo} onChange={e => setReportTo(e.target.value)} required /></label>
                </div>
              </>
            )}
          </div>
        )}

        {error && <div className="inline-error"><CircleAlert size={16} /> {error}</div>}
        <div className="modal-actions">
          <button type="button" className="secondary-btn" onClick={onClose}>Cancel</button>
          <button className="primary-btn" disabled={busy}><Plus size={17} /> {busy ? "Publishing to Outbox…" : "Enqueue job"}</button>
        </div>
      </form>
    </div>
  );
}

function AdminConsoleModal({ onClose, onNotice }) {
  const [adminKey, setAdminKey] = useState("");
  const [health, setHealth] = useState(null);
  const [deadEvents, setDeadEvents] = useState([]);
  const [failedJobs, setFailedJobs] = useState([]);
  const [loading, setLoading] = useState(false);
  const [tab, setTab] = useState("overview");
  const [error, setError] = useState("");

  const refresh = useCallback(async () => {
    if (!adminKey) return;
    setLoading(true);
    setError("");
    try {
      const [h, dead, failed] = await Promise.all([
        adminApi("/admin/reliability/health", adminKey),
        adminApi("/admin/outbox/dead", adminKey),
        adminApi("/admin/jobs/failed", adminKey)
      ]);
      setHealth(h);
      setDeadEvents(dead.deadEvents || []);
      setFailedJobs(failed.failedJobs || []);
    } catch (err) {
      setError(err.message);
    } finally {
      setLoading(false);
    }
  }, [adminKey]);

  useEffect(() => {
    refresh();
  }, [refresh]);

  async function replayEvent(eventId) {
    try {
      await adminApi(`/admin/outbox/${eventId}/replay`, adminKey, { method: "POST" });
      onNotice(`Dead-letter event #${eventId} reset for immediate replay.`);
      refresh();
    } catch (err) {
      setError(err.message);
    }
  }

  async function retryJob(jobId) {
    try {
      await adminApi(`/admin/jobs/${jobId}/retry`, adminKey, { method: "POST" });
      onNotice(`Job ${jobId.slice(0, 8)} reset to queued with fresh outbox event.`);
      refresh();
    } catch (err) {
      setError(err.message);
    }
  }

  return (
    <div className="modal-backdrop" onMouseDown={e => { if (e.target === e.currentTarget) onClose(); }}>
      <section className="modal-card admin-modal-card">
        <div className="modal-heading">
          <div><span className="tiny-label">SYSTEM TELEMETRY</span><h2>Reliability & Operations Console</h2></div>
          <button className="icon-btn" onClick={onClose}>×</button>
        </div>

        <div className="admin-key-row">
          <label style={{ flex: 1, margin: 0 }}>Admin API Secret Key
            <input type="password" value={adminKey} onChange={e => setAdminKey(e.target.value)} placeholder="Enter ADMIN_API_KEY" />
          </label>
          <button className="secondary-btn" onClick={refresh} disabled={loading} style={{ alignSelf: "flex-end" }}><RefreshCw size={14} /> Verify & Refresh</button>
        </div>

        {error && <div className="inline-error"><CircleAlert size={16} /> {error}</div>}

        {health && (
          <div className="admin-metrics-grid">
            <div className="admin-stat-chip"><span>Outbox Pending</span><b>{health.outbox?.pending || 0}</b></div>
            <div className="admin-stat-chip"><span>Dead Letters</span><b style={{ color: health.outbox?.dead > 0 ? "var(--red)" : "inherit" }}>{health.outbox?.dead || 0}</b></div>
            <div className="admin-stat-chip"><span>Active Leases</span><b>{health.leases?.activeRunning || 0}</b></div>
            <div className="admin-stat-chip"><span>BullMQ State</span><b style={{ color: "var(--green)" }}>{health.bullmq?.status || "online"}</b></div>
          </div>
        )}

        <div className="mode-toggle-bar" style={{ marginTop: 15 }}>
          <button className={`mode-btn ${tab === "overview" ? "active" : ""}`} onClick={() => setTab("overview")}>Dead-Letter Queue ({deadEvents.length})</button>
          <button className={`mode-btn ${tab === "failed" ? "active" : ""}`} onClick={() => setTab("failed")}>Terminal Failed Jobs ({failedJobs.length})</button>
        </div>

        {tab === "overview" && (
          <div className="admin-table-wrap">
            {deadEvents.length === 0 ? (
              <div className="admin-empty">Zero dead letters in outbox. Pipeline is clean.</div>
            ) : (
              <table className="admin-table">
                <thead>
                  <tr><th>EVENT ID</th><th>JOB ID</th><th>ATTEMPTS</th><th>LAST ERROR</th><th>ACTION</th></tr>
                </thead>
                <tbody>
                  {deadEvents.map(e => (
                    <tr key={e.id}>
                      <td>#{e.id}</td>
                      <td><code>{e.job_id.slice(0, 8)}</code></td>
                      <td>{e.attempts}</td>
                      <td className="error-text-cell">{e.last_error || "Max attempts exceeded"}</td>
                      <td><button className="primary-btn tiny-btn" onClick={() => replayEvent(e.id)}><RotateCcw size={12} /> Replay</button></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        )}

        {tab === "failed" && (
          <div className="admin-table-wrap">
            {failedJobs.length === 0 ? (
              <div className="admin-empty">No permanently failed jobs recorded.</div>
            ) : (
              <table className="admin-table">
                <thead>
                  <tr><th>JOB ID</th><th>TYPE</th><th>FAILED AT</th><th>ERROR DETAILS</th><th>ACTION</th></tr>
                </thead>
                <tbody>
                  {failedJobs.map(j => (
                    <tr key={j.id}>
                      <td><code>{j.id.slice(0, 8)}</code></td>
                      <td>{j.type}</td>
                      <td>{prettyDate(j.completed_at)}</td>
                      <td className="error-text-cell">{j.error_message}</td>
                      <td><button className="primary-btn tiny-btn" onClick={() => retryJob(j.id)}><RotateCcw size={12} /> Retry Job</button></td>
                    </tr>
                  ))}
                </tbody>
              </table>
            )}
          </div>
        )}

        <div className="modal-actions">
          <button className="secondary-btn" onClick={onClose}>Close</button>
        </div>
      </section>
    </div>
  );
}

function JobDetails({ job, onClose }) {
  const imageKey = job.result?.outputKey;
  const [preview, setPreview] = useState("");
  const [artifactError, setArtifactError] = useState("");
  useEffect(() => {
    if (!imageKey) return;
    const controller = new AbortController();
    let url;
    fetchArtifact(imageKey, false, controller.signal).then(blob => {
      if (!controller.signal.aborted) {
        url = URL.createObjectURL(blob);
        setPreview(url);
      }
    }).catch(error => {
      if (!controller.signal.aborted) setArtifactError(error.message);
    });
    return () => {
      controller.abort();
      if (url) URL.revokeObjectURL(url);
    };
  }, [imageKey]);

  async function downloadArtifact(key) {
    setArtifactError("");
    try {
      const url = URL.createObjectURL(await fetchArtifact(key, true));
      const link = document.createElement("a");
      link.href = url;
      link.download = key.split("/").pop();
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (error) {
      setArtifactError(error.message);
    }
  }

  return (
    <div className="modal-backdrop" onMouseDown={e => { if (e.target === e.currentTarget) onClose(); }}>
      <section className="modal-card details-card">
        <div className="modal-heading">
          <div><span className="tiny-label">EXECUTION DETAILS</span><h2>Job {job.id.slice(0, 8)}…</h2></div>
          <button className="icon-btn" onClick={onClose}>×</button>
        </div>

        <div className="details-status">
          <StatusBadge status={job.status} />
          <span className={`priority priority-${job.priority}`}>{job.priority} priority</span>
        </div>

        <Detail label="Job UUID" value={job.id} />
        <Detail label="Task Type" value={job.type} />
        <Detail label="Created" value={prettyDate(job.created_at)} />
        <Detail label="Started" value={prettyDate(job.started_at)} />
        <Detail label="Completed" value={prettyDate(job.completed_at)} />
        <Detail label="Attempts" value={job.attempts} />

        {/* Real Task Interactive Artifact Outputs */}
        {job.status === "completed" && job.result && (
          <div className="artifact-result-card">
            <div className="artifact-header">
              <span className="tiny-label">OUTPUT ARTIFACT</span>
              <span className="badge-green"><CheckCircle2 size={13} /> Verified Execution</span>
            </div>

            {job.type === "image_processing" && (
              <div className="image-artifact-display">
                {preview && (
                  <div className="artifact-image-container">
                    <img src={preview} alt="Processed output" className="processed-img-preview" />
                  </div>
                )}
                <div className="artifact-meta-grid">
                  <div><span>Dimensions:</span> <b>{job.result.outputDimensions?.width} × {job.result.outputDimensions?.height} px</b></div>
                  <div><span>Size:</span> <b>{formatBytes(job.result.outputSizeBytes)} ({job.result.reduction} reduction)</b></div>
                  <div><span>Format:</span> <b style={{ textTransform: "uppercase" }}>{job.result.format}</b></div>
                  <div><span>Latency:</span> <b>{job.result.durationMs} ms</b></div>
                </div>
                {job.result.outputKey && (
                  <button onClick={() => downloadArtifact(job.result.outputKey)} className="primary-btn artifact-action-btn">
                    <Download size={16} /> Download Processed Image
                  </button>
                )}
              </div>
            )}

            {job.type === "email" && (
              <div className="email-artifact-display">
                <div className="artifact-meta-grid">
                  <div><span>Recipient:</span> <b>{job.result.recipient}</b></div>
                  <div><span>Subject:</span> <b>{job.result.subject}</b></div>
                  <div><span>Message ID:</span> <small><code>{job.result.messageId}</code></small></div>
                  <div><span>SMTP Processing Time:</span> <b>{job.result.durationMs} ms</b></div>
                </div>
                {job.result.previewUrl && (
                  <a href={job.result.previewUrl} target="_blank" rel="noopener noreferrer" className="primary-btn artifact-action-btn ethereal-btn">
                    <ExternalLink size={16} /> Open Email in Ethereal Viewer ↗
                  </a>
                )}
              </div>
            )}

            {job.type === "report_generation" && (
              <div className="report-artifact-display">
                <div className="artifact-meta-grid">
                  <div><span>Interval:</span> <b>{job.result.from} → {job.result.to}</b></div>
                  <div><span>Aggregated Rows:</span> <b>{job.result.totalRows}</b></div>
                  <div><span>Success Rate:</span> <b>{job.result.summary?.successRate}</b></div>
                  <div><span>File Size:</span> <b>{formatBytes(job.result.fileSizeBytes)}</b></div>
                </div>
                {job.result.reportKey && (
                  <button onClick={() => downloadArtifact(job.result.reportKey)} className="primary-btn artifact-action-btn">
                    <Download size={16} /> Download CSV Report
                  </button>
                )}
              </div>
            )}
          </div>
        )}

        {artifactError && <div className="inline-error">{artifactError}</div>}
        <div className="json-section">
          <span className="tiny-label">SUBMITTED PAYLOAD</span>
          <pre>{JSON.stringify(job.payload, null, 2)}</pre>
        </div>

        {job.error_message && (
          <div className="inline-error"><CircleAlert size={16} /> {job.error_message}</div>
        )}

        <button className="secondary-btn full-btn" onClick={onClose}>Close details</button>
      </section>
    </div>
  );
}

function AppDashboard({ user, onLogout }) {
  const [jobs, setJobs] = useState([]);
  const [stats, setStats] = useState({ queued: 0, running: 0, completed: 0, failed: 0, cancelled: 0 });
  const [loading, setLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [filter, setFilter] = useState("all");
  const [showCreate, setShowCreate] = useState(false);
  const [showAdmin, setShowAdmin] = useState(false);
  const [notice, setNotice] = useState("");
  const [error, setError] = useState("");
  const [selectedJob, setSelectedJob] = useState(null);
  const [sseConnected, setSseConnected] = useState(false);

  const load = useCallback(async (quiet = false) => {
    if (quiet) setRefreshing(true); else setLoading(true);
    try {
      const [jobData, statData] = await Promise.all([
        api(`/jobs?limit=50${filter !== "all" ? `&status=${filter}` : ""}`),
        api("/jobs/stats")
      ]);
      setJobs(jobData.items);
      setStats(statData.stats);
      setError("");
    } catch (err) {
      if (err.status === 401) { onLogout(); return; }
      setError(err.message);
    } finally {
      setLoading(false);
      setRefreshing(false);
    }
  }, [filter, onLogout]);

  useEffect(() => { load(); }, [load]);

  // Real-time Server-Sent Events (SSE) Stream Listener
  useEffect(() => {
    const controller = new AbortController();
    let retry;
    async function connect() {
      try {
        await subscribeToJobs(controller.signal, () => setSseConnected(true), () => load(true));
      } catch {
        // Polling continues while the stream reconnects.
      }
      if (!controller.signal.aborted) {
        setSseConnected(false);
        retry = setTimeout(connect, 2000);
      }
    }
    connect();
    return () => {
      controller.abort();
      clearTimeout(retry);
    };
  }, [load]);

  // Fallback Polling every 12 seconds in case SSE disconnects
  useEffect(() => {
    const timer = setInterval(() => {
      if (!sseConnected) load(true);
    }, 12000);
    return () => clearInterval(timer);
  }, [load, sseConnected]);

  const total = useMemo(() => Object.values(stats).reduce((sum, count) => sum + count, 0), [stats]);

  async function cancelJob(job) {
    try {
      await api(`/jobs/${job.id}/cancel`, { method: "PATCH" });
      setNotice("Job cancelled.");
      setTimeout(() => setNotice(""), 2500);
      await load(true);
    } catch (err) { setError(err.message); }
  }

  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand"><span className="brand-icon"><Layers3 size={20} /></span><span>TaskFlow</span></div>
        <div className="workspace-label">WORKSPACE</div>
        <div className="nav-item active"><Activity size={17} /> Job Overview <span className="nav-count">{total}</span></div>
        <div className="nav-item" onClick={() => setShowAdmin(true)} style={{ cursor: "pointer" }}><ShieldAlert size={17} /> Reliability & Admin</div>

        <div className="sidebar-bottom">
          <div className="system-status">
            <span className="pulse-dot" style={{ background: sseConnected ? "var(--green)" : "var(--amber)" }} />
            <div>
              <b>{sseConnected ? "Live SSE Stream" : "Polling Mode"}</b>
              <small>{sseConnected ? "Sub-millisecond push" : "Syncing periodically"}</small>
            </div>
          </div>
          <div className="user-card">
            <div className="avatar">{(user.name || user.email).slice(0, 1).toUpperCase()}</div>
            <div className="user-info"><b>{user.name || user.email}</b><small>{user.email}</small></div>
            <button title="Sign out" className="icon-btn logout-btn" onClick={onLogout}><LogOut size={16} /></button>
          </div>
        </div>
      </aside>

      <main className="main-content">
        <header className="topbar">
          <div className="breadcrumbs">Workspace <span>/</span> <b>Job Pipeline</b></div>
          <div className="top-actions">
            <span className={`live-pill ${sseConnected ? "active" : ""}`}>
              <span className="pulse-dot" /> {sseConnected ? "REAL-TIME SSE" : "CONNECTED"}
            </span>
            <button className="secondary-btn" onClick={() => setShowAdmin(true)} title="Open Reliability Console"><ShieldAlert size={15} /> Reliability</button>
            <button className="icon-btn refresh-btn" onClick={() => load(true)} title="Refresh"><RefreshCw size={17} className={refreshing ? "spin" : ""} /></button>
            <button className="primary-btn" onClick={() => setShowCreate(true)}><Plus size={17} /> Create job</button>
          </div>
        </header>

        <section className="page-heading">
          <div>
            <div className="eyebrow"><Zap size={14} /> DISTRIBUTED EXECUTION PIPELINE</div>
            <h1>TaskFlow Pipeline<span className="heading-period">.</span></h1>
            <p>Real-time background processing powered by PostgreSQL transactional outbox, BullMQ, and fenced workers.</p>
          </div>
          <div className="heading-mark"><Layers3 size={28} /><span>PRODUCTION READY</span></div>
        </section>

        {error && <div className="banner-error"><CircleAlert size={17} /> {error}<button onClick={() => setError("")}>Dismiss</button></div>}
        {notice && <div className="banner-success"><CheckCircle2 size={17} /> {notice}</div>}

        <section className="stat-grid">
          <StatCard label="Total jobs" value={total} icon={<Layers3 size={18} />} tone="violet" hint="All-time submissions" />
          <StatCard label="Queued" value={stats.queued} icon={<Clock3 size={18} />} tone="amber" hint="Waiting in BullMQ" />
          <StatCard label="Running" value={stats.running} icon={<Activity size={18} />} tone="blue" hint="Fenced worker lease active" />
          <StatCard label="Completed" value={stats.completed} icon={<CheckCircle2 size={18} />} tone="green" hint="Output artifact generated" />
          <StatCard label="Failed" value={stats.failed} icon={<CircleAlert size={18} />} tone="red" hint="Retries exhausted" />
        </section>

        <section className="panel jobs-panel">
          <div className="panel-heading">
            <div><h2>Processing Queue</h2><p>Latest tasks, active leases, and execution results</p></div>
            <div className="panel-tools">
              <span className="count-chip">{jobs.length} jobs</span>
              <select className="filter-select" value={filter} onChange={e => setFilter(e.target.value)}>
                <option value="all">All statuses</option>
                <option value="queued">Queued</option>
                <option value="running">Running</option>
                <option value="completed">Completed</option>
                <option value="failed">Failed</option>
                <option value="cancelled">Cancelled</option>
              </select>
            </div>
          </div>

          {loading ? (
            <div className="loading-state"><span className="loader" /> Loading queue telemetry…</div>
          ) : jobs.length === 0 ? (
            <div className="empty-state">
              <div className="empty-icon"><ArrowDownToLine size={23} /></div>
              <h3>Queue is clear</h3>
              <p>Submit an image, email, or report task to trigger background execution.</p>
              <button className="primary-btn" onClick={() => setShowCreate(true)}><Plus size={16} /> Create your first job</button>
            </div>
          ) : (
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>TASK ID</th>
                    <th>TYPE</th>
                    <th>PRIORITY</th>
                    <th>STATUS</th>
                    <th>SUBMITTED</th>
                    <th>ATTEMPTS</th>
                    <th>ACTIONS</th>
                  </tr>
                </thead>
                <tbody>
                  {jobs.map(job => (
                    <tr key={job.id} onClick={() => setSelectedJob(job)} className="job-row">
                      <td>
                        <div className="job-id">
                          <span className="job-mini-icon">
                            {job.type === "image_processing" ? <ImageIcon size={15} /> : job.type === "email" ? <Mail size={15} /> : <FileText size={15} />}
                          </span>
                          <div><b>{job.id.slice(0, 8)}</b><small>{job.id}</small></div>
                        </div>
                      </td>
                      <td><span className="type-label">{job.type.replaceAll("_", " ")}</span></td>
                      <td><span className={`priority priority-${job.priority}`}>{job.priority}</span></td>
                      <td><StatusBadge status={job.status} /></td>
                      <td className="date-cell">{prettyDate(job.created_at)}</td>
                      <td className="attempts-cell">{job.attempts}</td>
                      <td>
                        <div className="row-actions" onClick={e => e.stopPropagation()}>
                          <button className="text-btn" onClick={() => setSelectedJob(job)}>Inspect <ArrowUpRight size={14} /></button>
                          {job.status === "queued" && (
                            <button className="cancel-btn" title="Cancel job" onClick={() => cancelJob(job)}><Ban size={15} /></button>
                          )}
                        </div>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}

          <div className="panel-footer">
            <span>Real-time SSE push connected · Transactional outbox guaranteed</span>
            <span><span className="pulse-dot" /> PostgreSQL 16 · BullMQ · Fenced Leases</span>
          </div>
        </section>

        <footer className="page-footer">
          <span>TaskFlow Distributed Job Platform</span>
          <span>Transactional Outbox <i /> Fencing Tokens <i /> Automated Reconciler</span>
        </footer>
      </main>

      {showCreate && (
        <CreateJobModal
          onClose={() => setShowCreate(false)}
          onCreated={() => {
            setNotice("Job submitted and enqueued via Transactional Outbox.");
            setTimeout(() => setNotice(""), 3000);
            load(true);
          }}
        />
      )}

      {showAdmin && (
        <AdminConsoleModal
          onClose={() => setShowAdmin(false)}
          onNotice={(msg) => {
            setNotice(msg);
            setTimeout(() => setNotice(""), 3000);
            load(true);
          }}
        />
      )}

      {selectedJob && <JobDetails job={selectedJob} onClose={() => setSelectedJob(null)} />}
    </div>
  );
}

function StatCard({ label, value, icon, tone, hint }) {
  return (
    <div className="stat-card">
      <div className={`stat-icon ${tone}`}>{icon}</div>
      <div className="stat-label">{label}</div>
      <div className="stat-value">{value}</div>
      <div className="stat-hint">{hint}</div>
    </div>
  );
}

function StatusBadge({ status }) {
  const icons = {
    queued: <Clock3 size={13} />,
    running: <Activity size={13} />,
    completed: <CheckCircle2 size={13} />,
    failed: <CircleAlert size={13} />,
    cancelled: <Ban size={13} />
  };
  return <span className={`status-badge status-${status}`}>{icons[status]} {statusLabels[status] || status}</span>;
}

function Detail({ label, value }) {
  return <div className="detail-row"><span>{label}</span><b>{value ?? "—"}</b></div>;
}

export default function App() {
  const [user, setUser] = useState(null);
  const [checking, setChecking] = useState(hasToken());

  const logout = useCallback(() => {
    clearToken();
    setUser(null);
    setChecking(false);
  }, []);

  useEffect(() => {
    if (!hasToken()) { setChecking(false); return; }
    api("/auth/me")
      .then(result => setUser(result.user))
      .catch(() => clearToken())
      .finally(() => setChecking(false));
  }, []);

  if (checking) return <div className="boot-screen"><span className="loader" /> Authenticating secure session…</div>;
  if (!user) return <AuthScreen onAuth={setUser} />;
  return <AppDashboard user={user} onLogout={logout} />;
}
