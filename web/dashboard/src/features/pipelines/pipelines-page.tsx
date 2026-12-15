import { QueryError } from "@/components/query-error"
import { Link } from "react-router"

import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { usePipelines } from "@/features/pipelines/queries"

export function PipelinesPage() {
  const { data, error, isPending } = usePipelines()

  let body
  if (isPending) {
    body = <p>Loading…</p>
  } else if (error) {
    body = <QueryError error={error} />
  } else if (data.pipelines.length === 0) {
    body = <p>No pipelines yet.</p>
  } else {
    body = (
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Namespace</TableHead>
            <TableHead>Name</TableHead>
            <TableHead>Stages</TableHead>
            <TableHead>Generation</TableHead>
            <TableHead>Observed</TableHead>
            <TableHead>Runs</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {data.pipelines.map((p) => (
            <TableRow key={`${p.namespace}/${p.name}`}>
              <TableCell>{p.namespace}</TableCell>
              <TableCell>
                <Link to={`/pipelines/${p.namespace}/${p.name}`}>{p.name}</Link>
              </TableCell>
              <TableCell>{p.stageCount}</TableCell>
              <TableCell>{p.generation}</TableCell>
              <TableCell>{new Date(p.observedAt).toLocaleString()}</TableCell>
              <TableCell>
                <Link
                  aria-label={`Runs of ${p.namespace}/${p.name}`}
                  to={`/runs?${new URLSearchParams({ namespace: p.namespace, pipeline: p.name })}`}
                >
                  Runs
                </Link>
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    )
  }

  return (
    <main className="p-6">
      <h1 className="mb-4 text-xl font-semibold">Pipelines</h1>
      {body}
    </main>
  )
}
