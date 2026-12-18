export type WorkflowPhase =
  | "Pending"
  | "Running"
  | "Succeeded"
  | "Failed"
  | "Suspended"
  | "Cancelled";

export type StagePhase =
  | "Pending"
  | "Ready"
  | "Running"
  | "Retrying"
  | "WaitingApproval"
  | "Succeeded"
  | "Failed"
  | "Skipped";

export interface OverviewStats {
  namespace: string | null;
  total_workflows: number;
  pending_workflows: number;
  queued_workflows: number;
  running_workflows: number;
  succeeded_workflows: number;
  failed_workflows: number;
  suspended_workflows: number;
  cancelled_workflows: number;
  active_stages: number;
  succeeded_stages: number;
  failed_stages: number;
  by_phase: Record<string, number>;
}

export interface WorkflowSummary {
  name: string;
  namespace: string;
  uid?: string | null;
  phase: WorkflowPhase;
  suspend: boolean;
  queued: boolean;
  stage_count: number;
  active_stages: number;
  succeeded_stages: number;
  failed_stages: number;
  message?: string | null;
  started_at?: string | null;
  finished_at?: string | null;
  created_at?: string | null;
}

export interface WorkflowListResponse {
  items: WorkflowSummary[];
  total: number;
  page: number;
  page_size: number;
  has_next: boolean;
}

export interface StageSpec {
  name: string;
  image: string;
  command?: string[];
  args?: string[];
  dependsOn?: string[];
  requiresApproval?: boolean;
}

export interface StageStatus {
  phase: StagePhase;
  attempts: number;
  current_job_name?: string | null;
  reason?: string | null;
  message?: string | null;
  next_retry_at?: string | null;
  last_exit_code?: number | null;
}

export interface WorkflowDetail {
  api_version: string;
  kind: string;
  metadata: {
    name: string;
    namespace: string;
    uid?: string | null;
    generation?: number | null;
    annotations?: Record<string, string>;
  };
  spec: {
    stages: StageSpec[];
    maxParallelStages?: number;
    failurePolicy?: string;
    suspend?: boolean;
  };
  status: {
    phase: WorkflowPhase;
    message?: string | null;
    active_stages: number;
    succeeded_stages: number;
    failed_stages: number;
    stages: Record<string, StageStatus>;
  };
  execution_levels: string[][];
  queued: boolean;
}

export interface DAGNode {
  id: string;
  stage_name: string;
  level: number;
  depends_on: string[];
  phase: StagePhase;
  attempts: number;
  current_job_name?: string | null;
}

export interface DAGEdge {
  id: string;
  source: string;
  target: string;
}

export interface DAGTopology {
  workflow_name: string;
  namespace: string;
  topological_order: string[];
  execution_levels: string[][];
  nodes: DAGNode[];
  edges: DAGEdge[];
}

export interface SchedulingExplanation {
  stage_name: string;
  phase: StagePhase;
  reason_code: string;
  explanation: string;
  blocking_dependencies: string[];
  next_retry_at?: string | null;
  attempts: number;
}

export interface TimelineEntry {
  timestamp?: string | null;
  kind: "attempt_started" | "attempt_succeeded" | "attempt_failed" | "event";
  stage_name?: string | null;
  attempt?: number | null;
  job_name?: string | null;
  reason: string;
  message: string;
  exit_code?: number | null;
}
