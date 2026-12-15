import { QueryError } from "@/components/query-error"
import { Link, useParams } from "react-router"

import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { RunStateBadge } from "@/features/runs/run-state-badge"
import {
  useCancelRun,
  useRetryRun,
  useRun,
  useRunTasks,
} from "@/features/runs/queries"
import {
  ApiError,
  type RunDetail,
  type RunStage,
  type TaskState,
} from "@/lib/api"
import { formatTime } from "@/lib/format"

const taskStates: readonly TaskState[] = [
  "queued",
  "assigned",
  "succeeded",
  "failed",
  "cancelled",
]

function stageStatus(run: RunDetail, stage: RunStage): string {
  if (stage.index < run.stageIndex) return "done"
  if (stage.index === run.stageIndex) return run.state
  return "pending"
}

function stageCounts(stage: RunStage): string {
  const parts = taskStates
    .filter((s) => stage.tasks[s] > 0)
    .map((s) => `${stage.tasks[s]} ${s}`)
  return [...parts, `${stage.total} total`].join(" · ")
}

export function RunDetailPage() {
  const { runId = "" } = useParams()
  const { data: run, error, isPending } = useRun(runId)
  const tasks = useRunTasks(runId, run?.state === "running")
  const cancel = useCancelRun(runId)
  const retry = useRetryRun(runId)

  if (isPending) return <main className="p-6">Loading…</main>
  if (error instanceof ApiError && error.status === 404) {
    return <main className="p-6">Run not found.</main>
  }
  if (error) {
    return (
      <main className="p-6">
        <QueryError error={error} />
      </main>
    )
  }

  const rows = tasks.data?.pages.flatMap((p) => p.tasks) ?? []
  let taskBody
  if (tasks.isPending) {
    taskBody = <p>Loading tasks…</p>
  } else if (tasks.error) {
    taskBody = <QueryError error={tasks.error} />
  } else if (rows.length === 0) {
    taskBody = <p>No tasks yet.</p>
  } else {
    taskBody = (
      <>
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Stage</TableHead>
              <TableHead>Batch</TableHead>
              <TableHead>State</TableHead>
              <TableHead>Attempt</TableHead>
              <TableHead>Worker</TableHead>
              <TableHead>Assigned</TableHead>
              <TableHead>Finished</TableHead>
              <TableHead>Error</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {rows.map((t) => (
              <TableRow key={t.id}>
                <TableCell>
                  {run.stages[t.stageIndex]?.name ?? t.name}
                </TableCell>
                <TableCell>{t.batchIndex}</TableCell>
                <TableCell>{t.state}</TableCell>
                <TableCell>{t.attempt}</TableCell>
                <TableCell>{t.workerId ?? "—"}</TableCell>
                <TableCell>{formatTime(t.assignedAt)}</TableCell>
                <TableCell>{formatTime(t.finishedAt)}</TableCell>
                <TableCell>{t.error?.message ?? ""}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
        {tasks.hasNextPage && (
          <button
            type="button"
            className="mt-4 rounded-md border px-3 py-1 text-sm"
            disabled={tasks.isFetchingNextPage}
            onClick={() => void tasks.fetchNextPage()}
          >
            Load more tasks
          </button>
        )}
      </>
    )
  }

  return (
    <main className="p-6">
      <h1 className="mb-2 text-xl font-semibold">Run {run.id}</h1>
      <div className="mb-4 flex flex-wrap items-center gap-4 text-sm">
        <Link to={`/pipelines/${run.namespace}/${run.pipeline}`}>
          {`${run.namespace}/${run.pipeline}`}
        </Link>
        <RunStateBadge state={run.state} />
        <span>Started {formatTime(run.startedAt)}</span>
        <span>Finished {formatTime(run.finishedAt)}</span>
      </div>
      {run.error && <p className="mb-4">Error: {run.error}</p>}

      <div className="mb-4 flex gap-2">
        {run.state === "running" && (
          <button
            type="button"
            className="rounded-md border px-3 py-1 text-sm"
            disabled={cancel.isPending}
            onClick={() => cancel.mutate()}
          >
            Cancel run
          </button>
        )}
        {run.state === "failed" && (
          <button
            type="button"
            className="rounded-md border px-3 py-1 text-sm"
            disabled={retry.isPending}
            onClick={() => retry.mutate()}
          >
            Retry run
          </button>
        )}
      </div>
      {cancel.error && <p role="alert">{cancel.error.message}</p>}
      {retry.error && <p role="alert">{retry.error.message}</p>}

      <h2 className="mb-2 font-semibold">Stages</h2>
      <ol aria-label="Stages" className="mb-6 space-y-1 text-sm">
        {run.stages.map((s) => (
          <li key={s.index}>
            <span className="font-medium">{s.name}</span>{" "}
            <span>{stageStatus(run, s)}</span> <span>{stageCounts(s)}</span>
          </li>
        ))}
      </ol>

      <h2 className="mb-2 font-semibold">Tasks</h2>
      {taskBody}
      <p className="mt-6 text-sm">
        <Link to="/runs">All runs</Link>
      </p>
    </main>
  )
}
