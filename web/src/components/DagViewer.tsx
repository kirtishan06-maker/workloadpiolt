import {
  Background,
  Controls,
  type Edge,
  type Node,
  ReactFlow,
} from "@xyflow/react";
import "@xyflow/react/dist/style.css";

import type { DAGTopology } from "../lib/types";

const PHASE_BORDER: Record<string, string> = {
  Succeeded: "#10b981",
  Running: "#38bdf8",
  Failed: "#f43f5e",
  Retrying: "#f59e0b",
  WaitingApproval: "#a855f7",
  Pending: "#64748b",
  Ready: "#22d3ee",
  Skipped: "#475569",
};

export function DagViewer({
  dag,
  onSelectStage,
}: {
  dag: DAGTopology;
  onSelectStage?: (stageName: string) => void;
}) {
  const levelCounts = new Map<number, number>();
  const nodes: Node[] = dag.nodes.map((n) => {
    const row = levelCounts.get(n.level) ?? 0;
    levelCounts.set(n.level, row + 1);
    return {
      id: n.id,
      position: { x: n.level * 240, y: row * 110 },
      data: { label: `${n.stage_name} (${n.phase})` },
      style: {
        background: "#0f172a",
        color: "#f8fafc",
        border: `2px solid ${PHASE_BORDER[n.phase] ?? "#64748b"}`,
        borderRadius: "10px",
        padding: "10px 14px",
        fontSize: "12px",
        width: 190,
      },
    };
  });

  const edges: Edge[] = dag.edges.map((e) => ({
    id: e.id,
    source: e.source,
    target: e.target,
    animated: true,
    style: { stroke: "#64748b" },
  }));

  return (
    <div className="h-[360px] w-full overflow-hidden rounded-lg border border-slate-800 bg-slate-950">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        fitView
        onNodeClick={(_evt, node) => onSelectStage?.(node.id)}
      >
        <Background color="#1e293b" gap={18} />
        <Controls />
      </ReactFlow>
    </div>
  );
}
