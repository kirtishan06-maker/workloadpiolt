import type {
  DAGTopology,
  OverviewStats,
  SchedulingExplanation,
  TimelineEntry,
  WorkflowDetail,
  WorkflowListResponse,
} from "./types";

const API_BASE = import.meta.env.VITE_API_BASE_URL ?? "";

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const token = window.localStorage.getItem("workloadpilot_token");
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    ...(init?.headers as Record<string, string> | undefined),
  };
  if (token) {
    headers.Authorization = `Bearer ${token}`;
  }

  const resp = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers,
  });

  if (!resp.ok) {
    let detail = `Request failed with status ${resp.status}`;
    try {
      const payload = (await resp.json()) as { message?: string };
      if (payload.message) detail = payload.message;
    } catch {
      // Keep HTTP status fallback
    }
    throw new Error(detail);
  }
  return (await resp.json()) as T;
}

export const api = {
  getOverview: (namespace?: string) =>
    request<OverviewStats>(
      `/api/v1/overview${namespace ? `?namespace=${encodeURIComponent(namespace)}` : ""}`,
    ),
  listWorkflows: (params: { namespace?: string; phase?: string; search?: string; page?: number }) => {
    const qs = new URLSearchParams();
    if (params.namespace) qs.set("namespace", params.namespace);
    if (params.phase) qs.set("phase", params.phase);
    if (params.search) qs.set("search", params.search);
    qs.set("page", String(params.page ?? 1));
    qs.set("page_size", "20");
    return request<WorkflowListResponse>(`/api/v1/workflows?${qs.toString()}`);
  },
  getWorkflow: (namespace: string, name: string) =>
    request<WorkflowDetail>(
      `/api/v1/workflows/${encodeURIComponent(namespace)}/${encodeURIComponent(name)}`,
    ),
  createWorkflow: (payload: {
    metadata: { name: string; namespace: string };
    spec: {
      stages: Array<{
        name: string;
        image: string;
        dependsOn: string[];
        requiresApproval: boolean;
      }>;
      maxParallelStages: number;
    };
  }) =>
    request<WorkflowDetail>("/api/v1/workflows", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  deleteWorkflow: (namespace: string, name: string) =>
    request(`/api/v1/workflows/${encodeURIComponent(namespace)}/${encodeURIComponent(name)}`, {
      method: "DELETE",
    }),
  suspendWorkflow: (namespace: string, name: string) =>
    request(
      `/api/v1/workflows/${encodeURIComponent(namespace)}/${encodeURIComponent(name)}/suspend`,
      { method: "POST" },
    ),
  resumeWorkflow: (namespace: string, name: string) =>
    request(
      `/api/v1/workflows/${encodeURIComponent(namespace)}/${encodeURIComponent(name)}/resume`,
      { method: "POST" },
    ),
  getDag: (namespace: string, name: string) =>
    request<DAGTopology>(
      `/api/v1/workflows/${encodeURIComponent(namespace)}/${encodeURIComponent(name)}/dag`,
    ),
  getExplanations: (namespace: string, name: string) =>
    request<{ decisions: SchedulingExplanation[] }>(
      `/api/v1/workflows/${encodeURIComponent(namespace)}/${encodeURIComponent(name)}/explanations`,
    ),
  getTimeline: (namespace: string, name: string) =>
    request<{ entries: TimelineEntry[] }>(
      `/api/v1/workflows/${encodeURIComponent(namespace)}/${encodeURIComponent(name)}/timeline`,
    ),
  approveStage: (namespace: string, name: string, stageName: string) =>
    request(
      `/api/v1/workflows/${encodeURIComponent(namespace)}/${encodeURIComponent(name)}/stages/${encodeURIComponent(stageName)}/approve`,
      { method: "POST" },
    ),
  rejectStage: (namespace: string, name: string, stageName: string) =>
    request(
      `/api/v1/workflows/${encodeURIComponent(namespace)}/${encodeURIComponent(name)}/stages/${encodeURIComponent(stageName)}/reject`,
      { method: "POST" },
    ),
};
