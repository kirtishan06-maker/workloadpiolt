import type { StagePhase, WorkflowPhase } from "../lib/types";

const COLORS: Record<string, string> = {
  Succeeded: "bg-emerald-500/20 text-emerald-300 border-emerald-500/40",
  Running: "bg-sky-500/20 text-sky-300 border-sky-500/40",
  Ready: "bg-cyan-500/20 text-cyan-300 border-cyan-500/40",
  Pending: "bg-slate-500/20 text-slate-300 border-slate-500/40",
  Retrying: "bg-amber-500/20 text-amber-300 border-amber-500/40",
  WaitingApproval: "bg-violet-500/20 text-violet-300 border-violet-500/40",
  Suspended: "bg-orange-500/20 text-orange-300 border-orange-500/40",
  Failed: "bg-rose-500/20 text-rose-300 border-rose-500/40",
  Cancelled: "bg-zinc-500/20 text-zinc-300 border-zinc-500/40",
  Skipped: "bg-slate-600/20 text-slate-400 border-slate-600/40",
};

export function PhaseBadge({ phase }: { phase: WorkflowPhase | StagePhase }) {
  const style = COLORS[phase] ?? COLORS.Pending;
  return (
    <span className={`inline-flex items-center rounded-full border px-2.5 py-0.5 text-xs font-medium ${style}`}>
      {phase}
    </span>
  );
}
