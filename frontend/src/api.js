const API_BASE = import.meta.env.VITE_API_URL || "/api";

export function getToken() {
  return localStorage.getItem("taskflow_token");
}

export async function subscribeToJobs(signal, onOpen, onChange) {
  const response = await fetch(`${API_BASE}/jobs/stream`, {
    signal,
    headers: { Authorization: `Bearer ${getToken()}` }
  });
  if (!response.ok) throw new Error("Job stream unavailable");
  onOpen();
  let pending = "";
  for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
    pending += chunk;
    const events = pending.split("\n\n");
    pending = events.pop();
    for (const event of events) {
      if (event.startsWith("data: ") && JSON.parse(event.slice(6)).event !== "connected") onChange();
    }
  }
}

export async function fetchArtifact(key, download, signal) {
  const action = download ? "download" : "view";
  const response = await fetch(`${API_BASE}/files/${action}?key=${encodeURIComponent(key)}`, {
    signal,
    headers: { Authorization: `Bearer ${getToken()}` }
  });
  if (!response.ok) throw new Error("Artifact unavailable");
  return response.blob();
}

export function api(path, options = {}) {
  const token = getToken();
  const headers = { ...options.headers };
  if (token) headers.Authorization = `Bearer ${token}`;
  return request(path, options, headers);
}

export function adminApi(path, adminKey, options = {}) {
  return request(path, options, { "x-admin-key": adminKey, ...options.headers }, "Admin request");
}

async function request(path, options, headers, label = "Request") {
  const isFormData = options.body instanceof FormData;
  if (options.body && !isFormData) {
    headers = { "Content-Type": "application/json", ...headers };
  }
  const response = await fetch(`${API_BASE}${path}`, {
    ...options,
    headers,
    body: isFormData ? options.body : (options.body ? JSON.stringify(options.body) : undefined)
  });

  const data = await response.json().catch(() => ({}));
  if (!response.ok) {
    const error = new Error(data.error || `${label} failed (${response.status})`);
    error.status = response.status;
    error.details = data.details;
    throw error;
  }
  return data;
}

export async function uploadFile(file) {
  const formData = new FormData();
  formData.append("file", file);
  return await api("/files/upload", {
    method: "POST",
    body: formData
  });
}

export function saveToken(value) {
  localStorage.setItem("taskflow_token", value);
}

export function clearToken() {
  localStorage.removeItem("taskflow_token");
}

export function hasToken() {
  return Boolean(getToken());
}
