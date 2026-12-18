import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { useNavigate, useParams } from "react-router-dom";

import { DagViewer } from "../components/DagViewer";
import { PhaseBadge } from "../components/PhaseBadge";
import { ErrorState, LoadingState } from "../components/StateViews";
import { api } from "../lib/api";

export function WorkflowDetailPage() {
  const { namespace = "default", name = "" } = useParams();
  const navigate = useNavigate();
  const qc = useQueryClient();
  const [selectedStage, setSelectedStage] = useState<string | null>(null);

  const wfQuery = useQuery({
    queryKey: ["workflow", namespace, name],
    queryFn: () => api.getWorkflow(namespace, name),
    refetchInterval: 5000,
  });

  const dagQuery = useQuery({
    queryKey: ["dag", namespace, name],
    queryFn: () => api.getDag(namespace, name),
    refetchInterval: 5000,
  });

  const expQuery = useQuery({
    queryKey: ["explanations", namespace, name],
    queryFn: () => api.getExplanations(namespace, name),
    refetchInterval: 5000,
  });

  const timelineQuery = useQuery({
    queryKey: ["timeline", namespace, name],
    queryFn: () => api.getTimeline(namespace, name),
    refetchInterval: 5000,
  });

  const refreshAll = () => {
    void qc.invalidateQueries({ queryKey: ["workflow", namespace, name] });
    void qc.invalidateQueries({ queryKey: ["dag", namespace, name] });
    void qc.invalidateQueries({ queryKey: ["explanations", namespace, name] });
    void qc.invalidateQueries({ queryKey: ["timeline", namespace, name] });
  };

  const suspendMut = useMutation({
    mutationFn: () => api.suspendWorkflow(namespace, name),
    onSuccess: refreshAll,
  });
  const resumeMut = useMutation({
    mutationFn: () => api.resumeWorkflow(namespace, name),
    onSuccess: refreshAll,
  });
  const deleteMut = useMutation({
    mutationFn: () => api.deleteWorkflow(namespace, name),
    onSuccess: () => navigate("/workflows"),
  });
  const approveMut = useMutation({
    mutationFn: (stage: string) => api.approveStage(namespace, name, stage),
    onSuccess: refreshAll,
  });
  const rejectMut = useMutation({
    mutationFn: (stage: string) => api.rejectStage(namespace, name, stage),
    onSuccess: refreshAll,
  });

  if (wfQuery.isLoading) return <LoadingState message="Loading workflow details..." />;
  if (wfQuery.error) return <ErrorState message={(wfQuery.error as Error).message} />;
  const wf = wfQuery.data;
  if (!wf) return <ErrorState message="Workflow not found." />;

  const activeStageName = selectedStage ?? wf.spec.stages[0]?.name ?? null;
  const activeStageStatus = activeStageName ? wf.status.stages[activeStageName] : undefined;

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div>
          <div className="flex items-center gap-3">
            <h1 className="text-2xl font-semibold text-white">{wf.metadata.name}</h1>
            <PhaseBadge phase={wf.status.phase} />
          </div>
          <p className="mt-1 text-xs text-slate-400">
            Namespace: {wf.metadata.namespace} · {wf.status.succeeded_stages}/{wf.spec.stages.length} stages succeeded
          </p>
        </div>

        <div className="flex gap-2">
          {wf.spec.suspend ? (
            <button
              onClick={() => resumeMut.mutate()}
              className="rounded-md bg-emerald-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-emerald-500"
            >
              Resume
            </button>
          ) : (
            <button
              onClick={() => suspendMut.mutate()}
              className="rounded-md bg-amber-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-amber-500"
            >
              Suspend
            </button>
          )}
          <button
            onClick={() => deleteMut.mutate()}
            className="rounded-md bg-rose-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-rose-500"
          >
            Delete
          </button>
        </div>
      </div>

      {dagQuery.data && (
        <section className="space-y-2">
          <h2 className="text-sm font-medium text-slate-200">DAG Execution Graph</h2>
          <DagViewer dag={dagQuery.data} onSelectStage={setSelectedStage} />
        </section>
      )}

      {activeStageName && activeStageStatus && (
        <section className="rounded-lg border border-slate-800 bg-slate-900 p-5">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div className="flex items-center gap-3">
              <h2 className="text-sm font-semibold text-white">Stage: {activeStageName}</h2>
              <PhaseBadge phase={activeStageStatus.phase} />
            </div>
            {activeStageStatus.phase === "WaitingApproval" && (
              <div className="flex gap-2">
                <button
                  onClick={() => approveMut.mutate(activeStageName)}
                  className="rounded bg-emerald-600 px-3 py-1 text-xs font-medium text-white hover:bg-emerald-500"
                >
                  Approve
                </button>
                <button
                  onClick={() => rejectMut.mutate(activeStageName)}
                  className="rounded bg-rose-600 px-3 py-1 text-xs font-medium text-white hover:bg-rose-500"
                >
                  Reject
                </button>
              </div>
            )}
          </div>
          <p className="mt-2 text-xs text-slate-400">
            Attempts: {activeStageStatus.attempts} · Job: {activeStageStatus.current_job_name ?? "—"} ·
            Reason: {activeStageStatus.reason ?? "—"}
          </p>
        </section>
      )}

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
        <section className="rounded-lg border border-slate-800 bg-slate-900 p-5">
          <h2 className="mb-3 text-sm font-semibold text-white">Scheduler Explanations</h2>
          <div className="space-y-2">
            {(expQuery.data?.decisions ?? []).map((d) => (
              <div
                key={d.stage_name}
                className="rounded border border-slate-800 bg-slate-950 p-3 text-xs"
              >
                <div className="flex items-center justify-between">
                  <span className="font-medium text-slate-100">{d.stage_name}</span>
                  <span className="rounded bg-slate-800 px-2 py-0.5 font-mono text-[11px] text-sky-300">
                    {d.reason_code}
                  </span>
                </div>
                <p className="mt-1 text-slate-400">{d.explanation}</p>
              </div>
            ))}
          </div>
        </section>

        <section className="rounded-lg border border-slate-800 bg-slate-900 p-5">
          <h2 className="mb-3 text-sm font-semibold text-white">Failure Replay Timeline</h2>
          <div className="max-h-80 space-y-2 overflow-y-auto">
            {(timelineQuery.data?.entries ?? []).length === 0 ? (
              <p className="text-xs text-slate-500">No execution events recorded yet.</p>
            ) : (
              (timelineQuery.data?.entries ?? []).map((e, idx) => (
                <div key={idx} className="rounded border border-slate-800 bg-slate-950 p-3 text-xs">
                  <div className="flex items-center justify-between text-slate-300">
                    <span className="font-medium">{e.reason}</span>
                    <span className="text-[11px] text-slate-500">{e.timestamp ?? "—"}</span>
                  </div>
                  <p className="mt-1 text-slate-400">{e.message}</p>
                </div>
              ))
            )}
          </div>
        </section>
      </div>
    </div>
  );
}
