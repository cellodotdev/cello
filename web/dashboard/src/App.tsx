import { Navigate, NavLink, Route, Routes } from "react-router"
import { useQueryClient } from "@tanstack/react-query"

import { AuthGate } from "@/features/auth/auth-gate"
import { PipelineDetailPage } from "@/features/pipelines/pipeline-detail-page"
import { PipelinesPage } from "@/features/pipelines/pipelines-page"
import { QueuesPage } from "@/features/queues/queues-page"
import { RunDetailPage } from "@/features/runs/run-detail-page"
import { RunsPage } from "@/features/runs/runs-page"
import { WorkersPage } from "@/features/workers/workers-page"
import { signOut, useCredential } from "@/lib/credential"

export default function App() {
  const credential = useCredential()
  const queryClient = useQueryClient()

  return (
    <>
      <nav className="flex items-center gap-4 border-b px-6 py-3 text-sm">
        <NavLink to="/pipelines">Pipelines</NavLink>
        <NavLink to="/runs">Runs</NavLink>
        <NavLink to="/queues">Queues</NavLink>
        <NavLink to="/workers">Workers</NavLink>
        {credential !== null && (
          <button
            type="button"
            className="ml-auto rounded-md border px-3 py-1"
            onClick={() => {
              signOut()
              queryClient.clear()
            }}
          >
            Sign out
          </button>
        )}
      </nav>
      <AuthGate>
        <Routes>
          <Route index element={<Navigate to="/pipelines" replace />} />
          <Route path="pipelines" element={<PipelinesPage />} />
          <Route
            path="pipelines/:namespace/:name"
            element={<PipelineDetailPage />}
          />
          <Route path="runs" element={<RunsPage />} />
          <Route path="runs/:runId" element={<RunDetailPage />} />
          <Route path="queues" element={<QueuesPage />} />
          <Route path="workers" element={<WorkersPage />} />
          <Route path="*" element={<p>Not found</p>} />
        </Routes>
      </AuthGate>
    </>
  )
}
