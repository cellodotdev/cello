import { QueryError } from "@/components/query-error"
import { Link } from "react-router"

import { Badge } from "@/components/ui/badge"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { useQueues } from "@/features/queues/queries"

/** Formats an age in seconds as 12s, 3m 4s or 2h 5m; zero is a dash. */
function formatAge(seconds: number): string {
  if (seconds <= 0) return "—"
  const total = Math.floor(seconds)
  if (total < 60) return `${total}s`
  if (total < 3600) return `${Math.floor(total / 60)}m ${total % 60}s`
  return `${Math.floor(total / 3600)}h ${Math.floor((total % 3600) / 60)}m`
}

export function QueuesPage() {
  const { data, error, isPending } = useQueues()

  let body
  if (isPending) {
    body = <p>Loading…</p>
  } else if (error) {
    body = <QueryError error={error} />
  } else if (data.queues.length === 0) {
    body = <p>No queues yet.</p>
  } else {
    body = (
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Task name</TableHead>
            <TableHead>Queued</TableHead>
            <TableHead>Assigned</TableHead>
            <TableHead>Oldest queued</TableHead>
            <TableHead>Workers</TableHead>
            <TableHead>Capacity</TableHead>
            <TableHead>Notes</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {data.queues.map((q) => (
            <TableRow key={q.taskName}>
              <TableCell>
                <Link
                  to={`/workers?${new URLSearchParams({ taskName: q.taskName })}`}
                >
                  {q.taskName}
                </Link>
              </TableCell>
              <TableCell>{q.queued}</TableCell>
              <TableCell>{q.assigned}</TableCell>
              <TableCell>{formatAge(q.oldestQueuedAgeSeconds)}</TableCell>
              <TableCell>{q.workers}</TableCell>
              <TableCell>{q.capacity}</TableCell>
              <TableCell className="space-x-1">
                {q.workers === 0 && (
                  <Badge variant="destructive">No workers</Badge>
                )}
                {q.queued + q.assigned === 0 && (
                  <Badge variant="outline">No open tasks</Badge>
                )}
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    )
  }

  return (
    <main className="p-6">
      <h1 className="mb-4 text-xl font-semibold">Queues</h1>
      {body}
    </main>
  )
}
