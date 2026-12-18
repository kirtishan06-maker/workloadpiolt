import { useMutation } from "@tanstack/react-query";
import { useState } from "react";
import { useNavigate } from "react-router-dom";

import { ErrorState } from "../components/StateViews";
import { api } from "../lib/api";

interface DraftStage {
  name: string;
  image: string;
  dependsOn: string;
  requiresApproval: boolean;
}

export function CreateWorkflowPage() {
  const navigate = useNavigate();
  const [name, setName] = useState("");
  const [namespace, setNamespace] = useState("default");
  const [maxParallel, setMaxParallel] = useState(4);
  const [stages, setStages] = useState<DraftStage[]>([
    { name: "extract", image: "ghcr.io/example/extract:1.0.0", dependsOn: "", requiresApproval: false },
  ]);

  const mutation = useMutation({
    mutationFn: () =>
      api.createWorkflow({
        metadata: { name: name.trim(), namespace: namespace.trim() },
        spec: {
          maxParallelStages: maxParallel,
          stages: stages.map((s) => ({
            name: s.name.trim(),
            image: s.image.trim(),
            dependsOn: s.dependsOn
              .split(",")
              .map((d) => d.trim())
              .filter(Boolean),
            requiresApproval: s.requiresApproval,
          })),
        },
      }),
    onSuccess: (created) => {
      navigate(`/workflows/${created.metadata.namespace}/${created.metadata.name}`);
    },
  });

  const updateStage = (idx: number, patch: Partial<DraftStage>) => {
    setStages((prev) => prev.map((s, i) => (i === idx ? { ...s, ...patch } : s)));
  };

  return (
    <div className="max-w-3xl space-y-6">
      <div>
        <h1 className="text-2xl font-semibold text-white">Create BatchWorkflow</h1>
        <p className="text-sm text-slate-400">
          Define stages and dependencies; WorkloadPilot validates DAG and security policy server-side.
        </p>
      </div>

      {mutation.error && <ErrorState message={(mutation.error as Error).message} />}

      <form
        className="space-y-6 rounded-lg border border-slate-800 bg-slate-900 p-6"
        onSubmit={(e) => {
          e.preventDefault();
          mutation.mutate();
        }}
      >
        <div className="grid grid-cols-1 gap-4 md:grid-cols-3">
          <label className="block text-xs text-slate-400">
            Workflow Name
            <input
              required
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="daily-etl"
              className="mt-1 w-full rounded-md border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
            />
          </label>
          <label className="block text-xs text-slate-400">
            Namespace
            <input
              required
              value={namespace}
              onChange={(e) => setNamespace(e.target.value)}
              className="mt-1 w-full rounded-md border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
            />
          </label>
          <label className="block text-xs text-slate-400">
            Max Parallel Stages
            <input
              type="number"
              min={1}
              max={100}
              value={maxParallel}
              onChange={(e) => setMaxParallel(Number(e.target.value))}
              className="mt-1 w-full rounded-md border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white"
            />
          </label>
        </div>

        <div className="space-y-3">
          <div className="flex items-center justify-between">
            <h2 className="text-sm font-medium text-slate-200">Stages & Dependencies</h2>
            <button
              type="button"
              onClick={() =>
                setStages((prev) => [
                  ...prev,
                  { name: "", image: "", dependsOn: "", requiresApproval: false },
                ])
              }
              className="rounded-md border border-slate-700 px-3 py-1 text-xs text-slate-200 hover:bg-slate-800"
            >
              + Add Stage
            </button>
          </div>

          {stages.map((st, idx) => (
            <div
              key={idx}
              className="grid grid-cols-1 gap-3 rounded-md border border-slate-800 bg-slate-950 p-4 md:grid-cols-12"
            >
              <input
                required
                placeholder="stage-name"
                value={st.name}
                onChange={(e) => updateStage(idx, { name: e.target.value })}
                className="rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 text-sm text-white md:col-span-3"
              />
              <input
                required
                placeholder="ghcr.io/org/image:tag"
                value={st.image}
                onChange={(e) => updateStage(idx, { image: e.target.value })}
                className="rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 text-sm text-white md:col-span-4"
              />
              <input
                placeholder="dependsOn (comma-sep)"
                value={st.dependsOn}
                onChange={(e) => updateStage(idx, { dependsOn: e.target.value })}
                className="rounded border border-slate-700 bg-slate-900 px-2.5 py-1.5 text-sm text-white md:col-span-3"
              />
              <label className="flex items-center gap-1.5 text-xs text-slate-300 md:col-span-2">
                <input
                  type="checkbox"
                  checked={st.requiresApproval}
                  onChange={(e) => updateStage(idx, { requiresApproval: e.target.checked })}
                />
                Approval Gate
              </label>
            </div>
          ))}
        </div>

        <button
          type="submit"
          disabled={mutation.isPending}
          className="rounded-md bg-sky-500 px-4 py-2 text-sm font-medium text-white hover:bg-sky-400 disabled:opacity-50"
        >
          {mutation.isPending ? "Submitting..." : "Create Workflow"}
        </button>
      </form>
    </div>
  );
}
