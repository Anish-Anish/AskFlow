// Every call the screens make to the Python server.

const BASE = "/api/v1";

async function request(path, { method = "GET", body, timeout = 20000 } = {}) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeout);
  try {
    const response = await fetch(BASE + path, {
      method,
      signal: controller.signal,
      headers: body ? { "Content-Type": "application/json" } : undefined,
      body: body ? JSON.stringify(body) : undefined,
    });
    const data = await response.json().catch(() => null);
    if (!response.ok) throw new Error(describe(data) || `Request failed (${response.status})`);
    return data;
  } finally {
    clearTimeout(timer);
  }
}

function describe(data) {
  const detail = data?.detail ?? data?.error;
  if (!detail) return "";
  if (typeof detail === "string") return detail;
  return [detail.error, ...(detail.issues || [])].filter(Boolean).join(" · ");
}

export const api = {
  // business user
  ask: (question, user) =>
    request("/pipelines/ask", {
      method: "POST",
      body: { question, requested_by: user.name, requested_by_role: user.role },
    }),
  status: (id) => request(`/pipelines/${id}/status`),
  answer: (id) => request(`/pipelines/${id}/answer`),
  history: (name) =>
    request(`/pipelines/history?requested_by=${encodeURIComponent(name)}&limit=30`),
  suggestions: () => request("/pipelines/suggestions"),
  remove: (id) => request(`/pipelines/${id}`, { method: "DELETE" }),
  library: () => request("/pipelines/library"),

  // data engineer
  queue: () => request("/review/queue"),
  detail: (id) => request(`/review/${id}`),
  save: (id, yaml, by) =>
    request(`/review/${id}/pipeline`, {
      method: "PUT",
      body: { pipeline_yaml: yaml, edited_by: by },
    }),
  reject: (id, by, reason) =>
    request(`/review/${id}/reject`, { method: "POST", body: { rejected_by: by, reason } }),
  deployed: () => request("/review/deployed"),
  preview: (id) => request(`/review/${id}/preview`, { timeout: 30000 }),
  stop: (id, by) => request(`/review/${id}/stop`, { method: "POST", body: { stopped_by: by } }),
  useExisting: (id, existingId, by) =>
    request(`/review/${id}/use-existing`, {
      method: "POST",
      body: { existing_id: existingId, approved_by: by },
    }),

  // monitoring (these ask other servers, so they may be slow)
  metrics: () => request("/monitor/metrics"),
  events: (table) => request(`/monitor/events?table=${table}&limit=20`, { timeout: 30000 }),
  platform: () => request("/platform/status", { timeout: 45000 }),
  mcp: () => request("/platform/mcp", { timeout: 60000 }),
};

// Approving streams one message per deployment step ("data: {...}" lines).
export async function approve(id, approvedBy, onStep) {
  const response = await fetch(`${BASE}/review/${id}/approve`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ approved_by: approvedBy }),
  });
  if (!response.ok) {
    const data = await response.json().catch(() => null);
    throw new Error(describe(data) || `Approval failed (${response.status})`);
  }
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });
    const lines = buffer.split("\n");
    buffer = lines.pop();
    for (const line of lines) {
      if (line.startsWith("data:")) onStep(JSON.parse(line.slice(5)));
    }
  }
}
