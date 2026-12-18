import { Link, Route, Routes } from "react-router-dom";

import { CreateWorkflowPage } from "../features/CreateWorkflowPage";
import { OverviewPage } from "../features/OverviewPage";
import { WorkflowDetailPage } from "../features/WorkflowDetailPage";
import { WorkflowsPage } from "../features/WorkflowsPage";

export function App() {
  return (
    <div className="min-h-screen bg-slate-950 text-slate-100">
      <header className="border-b border-slate-800 bg-slate-900/80 backdrop-blur">
        <div className="mx-auto flex max-w-7xl items-center justify-between px-6 py-3">
          <Link to="/" className="text-base font-bold tracking-tight text-white">
            Workload<span className="text-sky-400">Pilot</span>
          </Link>
          <nav className="flex items-center gap-6 text-sm text-slate-300">
            <Link to="/" className="hover:text-white">
              Overview
            </Link>
            <Link to="/workflows" className="hover:text-white">
              Workflows
            </Link>
            <Link to="/create" className="hover:text-white">
              Create
            </Link>
          </nav>
        </div>
      </header>

      <main className="mx-auto max-w-7xl px-6 py-8">
        <Routes>
          <Route path="/" element={<OverviewPage />} />
          <Route path="/workflows" element={<WorkflowsPage />} />
          <Route path="/create" element={<CreateWorkflowPage />} />
          <Route path="/workflows/:namespace/:name" element={<WorkflowDetailPage />} />
        </Routes>
      </main>
    </div>
  );
}
