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
import { RunStateBadge } from "@/features/runs/run-state-badge"
import { useRuns } from "@/features/runs/queries"
import { formatTime } from "@/lib/format"
import { runStates, type RunFilters, type RunState } from "@/lib/api"

function isRunState(value: string | null): value is RunState {
  return runStates.some((s) => s === value)
}

export function RunsPage() {
  const [params, setParams] = useSearchParams()
  const state = params.get("state")
  const filters: RunFilters = {
    namespace: params.get("namespace") ?? undefined,
    pipeline: params.get("pipeline") ?? undefined,
    state: isRunState(state) ? state : undefined,
  }
  const {
    data,
    error,
    isPending,
    hasNextPage,
    fetchNextPage,
    isFetchingNextPage,
  } = useRuns(filters)

  function selectState(value: string) {
    const next = new URLSearchParams(params)
    if (value === "") next.delete("state")
    else next.set("state", value)
    setParams(next)
  }

  const runs = data?.pages.flatMap((p) => p.runs) ?? []
  const scope = [filters.namespace, filters.pipeline].filter(Boolean).join("/")

  let body
  if (isPending) {
    body = <p>Loading…</p>
  } else if (error) {
    body = <QueryError error={error} />
  } else if (runs.length === 0) {
    body = <p>No runs yet.</p>
  } else {
    body = (
      <>
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Run</TableHead>
              <TableHead>Pipeline</TableHead>
              <TableHead>State</TableHead>
              <TableHead>Stage</TableHead>
              <TableHead>Scheduled</TableHead>
              <TableHead>Started</TableHead>
              <TableHead>Finished</TableHead>
              <TableHead>Error</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {runs.map((r) => (
              <TableRow key={r.id}>
                <TableCell>
                  <Link to={`/runs/${r.id}`}>{r.id.slice(0, 8)}</Link>
                </TableCell>
                <TableCell>{`${r.namespace}/${r.pipeline}`}</TableCell>
                <TableCell>
                  <RunStateBadge state={r.state} />
                </TableCell>
                <TableCell>{`${r.stage} (${r.stageIndex + 1}/${r.stageCount})`}</TableCell>
                <TableCell>{formatTime(r.scheduledAt)}</TableCell>
                <TableCell>{formatTime(r.startedAt)}</TableCell>
                <TableCell>{formatTime(r.finishedAt)}</TableCell>
                <TableCell>{r.error ?? ""}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
        {hasNextPage && (
          <button
            type="button"
            className="mt-4 rounded-md border px-3 py-1 text-sm"
            disabled={isFetchingNextPage}
            onClick={() => void fetchNextPage()}
          >
            Load more
          </button>
        )}
      </>
    )
  }

  return (
    <main className="p-6">
      <h1 className="mb-4 text-xl font-semibold">Runs</h1>
      <div className="mb-4 flex items-center gap-4 text-sm">
        <select
          aria-label="State"
          className="rounded-md border bg-background px-2 py-1"
          value={filters.state ?? ""}
          onChange={(e) => selectState(e.target.value)}
        >
          <option value="">All states</option>
          {runStates.map((s) => (
            <option key={s} value={s}>
              {s}
            </option>
          ))}
        </select>
        {scope !== "" && (
          <p>
            Filtered by {scope} <Link to="/runs">Clear</Link>
          </p>
        )}
      </div>
      {body}
    </main>
  )
}
