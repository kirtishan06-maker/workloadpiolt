import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { Link } from "react-router-dom";

import { PhaseBadge } from "../components/PhaseBadge";
import { EmptyState, ErrorState, LoadingState } from "../components/StateViews";
import { api } from "../lib/api";

export function WorkflowsPage() {
  const [search, setSearch] = useState("");
  const [phase, setPhase] = useState("");

  const { data, isLoading, error } = useQuery({
    queryKey: ["workflows", search, phase],
    queryFn: () =>
      api.listWorkflows({
        search: search || undefined,
        phase: phase || undefined,
        page: 1,
      }),
    refetchInterval: 8000,
  });

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-2xl font-semibold text-white">Workflows</h1>
          <p className="text-sm text-slate-400">BatchWorkflow custom resources in Kubernetes.</p>
        </div>
        <Link
          to="/create"
          className="rounded-md bg-sky-500 px-4 py-2 text-sm font-medium text-white hover:bg-sky-400"
        >
          New Workflow
        </Link>
      </div>

      <div className="flex flex-wrap gap-3">
        <input
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          placeholder="Search name or namespace..."
          className="w-64 rounded-md border border-slate-700 bg-slate-900 px-3 py-2 text-sm text-slate-100 placeholder-slate-500 focus:border-sky-500 focus:outline-none"
        />
        <select
          value={phase}
          onChange={(e) => setPhase(e.target.value)}
          className="rounded-md border border-slate-700 bg-slate-900 px-3 py-2 text-sm text-slate-100 focus:border-sky-500 focus:outline-none"
        >
          <option value="">All phases</option>
          <option value="Pending">Pending</option>
          <option value="Running">Running</option>
          <option value="Succeeded">Succeeded</option>
          <option value="Failed">Failed</option>
          <option value="Suspended">Suspended</option>
        </select>
      </div>

      {isLoading && <LoadingState message="Fetching workflows..." />}
      {error && <ErrorState message={(error as Error).message} />}
      {data && data.items.length === 0 && (
        <EmptyState
          title="No workflows found"
          description="Create a BatchWorkflow or adjust your search filters."
        />
      )}

      {data && data.items.length > 0 && (
        <div className="overflow-x-auto rounded-lg border border-slate-800 bg-slate-900">
          <table className="w-full text-left text-sm">
            <thead className="border-b border-slate-800 text-xs uppercase text-slate-400">
              <tr>
                <th className="px-4 py-3">Name</th>
                <th className="px-4 py-3">Namespace</th>
                <th className="px-4 py-3">Phase</th>
                <th className="px-4 py-3">Stages</th>
                <th className="px-4 py-3">Message</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800">
              {data.items.map((wf) => (
                <tr key={`${wf.namespace}/${wf.name}`} className="hover:bg-slate-800/40">
                  <td className="px-4 py-3 font-medium text-sky-300">
                    <Link to={`/workflows/${wf.namespace}/${wf.name}`}>{wf.name}</Link>
                  </td>
                  <td className="px-4 py-3 text-slate-300">{wf.namespace}</td>
                  <td className="px-4 py-3">
                    <PhaseBadge phase={wf.phase} />
                    {wf.queued && (
                      <span className="ml-2 text-xs text-amber-300">(Queued)</span>
                    )}
                  </td>
                  <td className="px-4 py-3 text-slate-300">
                    {wf.succeeded_stages}/{wf.stage_count}
                  </td>
                  <td className="px-4 py-3 text-xs text-slate-400">{wf.message ?? "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
