import { useQuery } from "@tanstack/react-query";
import { Bar, BarChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

import { EmptyState, ErrorState, LoadingState } from "../components/StateViews";
import { api } from "../lib/api";

export function OverviewPage() {
  const { data, isLoading, error } = useQuery({
    queryKey: ["overview"],
    queryFn: () => api.getOverview(),
    refetchInterval: 10000,
  });

  if (isLoading) return <LoadingState message="Loading cluster overview..." />;
  if (error) return <ErrorState message={(error as Error).message} />;
  if (!data) return <EmptyState title="No data" description="Cluster overview unavailable." />;

  const cards = [
    { label: "Total Workflows", value: data.total_workflows },
    { label: "Running", value: data.running_workflows },
    { label: "Queued", value: data.queued_workflows },
    { label: "Succeeded", value: data.succeeded_workflows },
    { label: "Failed", value: data.failed_workflows },
    { label: "Active Stages", value: data.active_stages },
  ];

  const chartData = Object.entries(data.by_phase).map(([phase, count]) => ({
    phase,
    count,
  }));

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-2xl font-semibold text-white">Overview</h1>
        <p className="text-sm text-slate-400">
          Live BatchWorkflow metrics sourced directly from Kubernetes state.
        </p>
      </div>

      <div className="grid grid-cols-2 gap-4 md:grid-cols-3 lg:grid-cols-6">
        {cards.map((c) => (
          <div key={c.label} className="rounded-lg border border-slate-800 bg-slate-900 p-4">
            <p className="text-xs text-slate-400">{c.label}</p>
            <p className="mt-1 text-2xl font-bold text-white">{c.value}</p>
          </div>
        ))}
      </div>

      <div className="rounded-lg border border-slate-800 bg-slate-900 p-6">
        <h2 className="mb-4 text-sm font-medium text-slate-200">Workflows by Phase</h2>
        <div className="h-64 w-full">
          <ResponsiveContainer width="100%" height="100%">
            <BarChart data={chartData}>
              <XAxis dataKey="phase" stroke="#94a3b8" fontSize={12} />
              <YAxis stroke="#94a3b8" fontSize={12} allowDecimals={false} />
              <Tooltip
                contentStyle={{ backgroundColor: "#0f172a", border: "1px solid #334155" }}
              />
              <Bar dataKey="count" fill="#38bdf8" radius={[6, 6, 0, 0]} />
            </BarChart>
          </ResponsiveContainer>
        </div>
      </div>
    </div>
  );
}
