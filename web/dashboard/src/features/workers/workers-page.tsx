import { QueryError } from "@/components/query-error"
import { Link, useSearchParams } from "react-router"

import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { useWorkers } from "@/features/workers/queries"
import type { Worker } from "@/lib/api"
import { formatTime } from "@/lib/format"

function workerStatus(w: Worker): string {
  if (w.draining) return "draining"
  return w.available ? "available" : "busy"
}

export function WorkersPage() {
  const [params] = useSearchParams()
  const taskName = params.get("taskName") ?? undefined
  const { data, error, isPending } = useWorkers({ taskName })

  let body
  if (isPending) {
    body = <p>Loading…</p>
  } else if (error) {
    body = <QueryError error={error} />
  } else if (data.workers.length === 0) {
    body = <p>No workers registered.</p>
  } else {
    body = (
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Name</TableHead>
            <TableHead>Tasks</TableHead>
            <TableHead>Lifecycle</TableHead>
            <TableHead>Active</TableHead>
            <TableHead>Status</TableHead>
            <TableHead>Registered</TableHead>
            <TableHead>Last seen</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {data.workers.map((w) => (
            <TableRow key={w.id}>
              <TableCell>{w.name}</TableCell>
              <TableCell>{w.tasks.join(", ")}</TableCell>
              <TableCell>{w.lifecycle}</TableCell>
              <TableCell>{`${w.activeTasks}/${w.capacity}`}</TableCell>
              <TableCell>{workerStatus(w)}</TableCell>
              <TableCell>{formatTime(w.registeredAt)}</TableCell>
              <TableCell>{formatTime(w.lastSeenAt)}</TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    )
  }

  return (
    <main className="p-6">
      <h1 className="mb-4 text-xl font-semibold">Workers</h1>
      {taskName && (
        <p className="mb-4 text-sm">
          Serving {taskName} <Link to="/workers">Clear</Link>
        </p>
      )}
      {body}
    </main>
  )
}
