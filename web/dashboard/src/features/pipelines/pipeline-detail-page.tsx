import { QueryError } from "@/components/query-error"
import { useState, type FormEvent } from "react"
import { Link, useNavigate, useParams } from "react-router"

import { Badge } from "@/components/ui/badge"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table"
import { usePipeline, useTriggerRun } from "@/features/pipelines/queries"
import { RunStateBadge } from "@/features/runs/run-state-badge"
import { ApiError, type Acceptance } from "@/lib/api"
import { formatTime } from "@/lib/format"

function describeAcceptance(a: Acceptance): string {
  return a.status === "True"
    ? a.status
    : `${a.status} (${a.reason}: ${a.message})`
}

export function PipelineDetailPage() {
  const { namespace = "", name = "" } = useParams()
  const { data: pipeline, error, isPending } = usePipeline(namespace, name)
  const navigate = useNavigate()
  const trigger = useTriggerRun(namespace, name)
  const [input, setInput] = useState("")
  const [inputError, setInputError] = useState(false)

  function submit(event: FormEvent) {
    event.preventDefault()
    setInputError(false)
    let parsed: unknown
    if (input.trim() !== "") {
      try {
        parsed = JSON.parse(input)
      } catch {
        setInputError(true)
        return
      }
    }
    // A new key per submission: each click on the button starts a run.
    trigger.mutate(
      { input: parsed, key: crypto.randomUUID() },
      { onSuccess: (run) => navigate(`/runs/${run.id}`) }
    )
  }

  if (isPending) return <main className="p-6">Loading…</main>
  if (error instanceof ApiError && error.status === 404) {
    return <main className="p-6">Pipeline not found.</main>
  }
  if (error) {
    return (
      <main className="p-6">
        <QueryError error={error} />
      </main>
    )
  }

  const runsQuery = new URLSearchParams({ namespace, pipeline: name })
  return (
    <main className="p-6">
      <h1 className="mb-4 flex items-center gap-3 text-xl font-semibold">
        {`${pipeline.namespace}/${pipeline.name}`}
        {pipeline.suspended && <Badge variant="outline">Suspended</Badge>}
      </h1>

      <dl className="mb-6 grid grid-cols-[max-content_1fr] gap-x-6 gap-y-1 text-sm">
        <dt className="font-medium">Schedule</dt>
        <dd>{pipeline.schedule ?? "None"}</dd>
        <dt className="font-medium">Next run</dt>
        <dd>{formatTime(pipeline.nextRunAt)}</dd>
        <dt className="font-medium">Accepted</dt>
        <dd>{describeAcceptance(pipeline.accepted)}</dd>
      </dl>

      <h2 className="mb-2 font-semibold">Trigger a run</h2>
      <form
        aria-label="Trigger run"
        className="mb-6 space-y-2"
        onSubmit={submit}
      >
        {pipeline.suspended && (
          <p className="text-sm">
            Pipeline is suspended; runs cannot be triggered.
          </p>
        )}
        <fieldset disabled={pipeline.suspended} className="space-y-2">
          <textarea
            aria-label="Input (JSON)"
            className="block w-full max-w-xl rounded-md border bg-background p-2 font-mono text-sm"
            rows={4}
            value={input}
            onChange={(e) => setInput(e.target.value)}
          />
          <button
            type="submit"
            className="rounded-md border px-3 py-1 text-sm"
            disabled={trigger.isPending}
          >
            Trigger run
          </button>
        </fieldset>
        {inputError && <p role="alert">Input must be valid JSON.</p>}
        {trigger.error && <p role="alert">{trigger.error.message}</p>}
      </form>

      <h2 className="mb-2 font-semibold">Stages</h2>
      <Table className="mb-6">
        <TableHeader>
          <TableRow>
            <TableHead>Name</TableHead>
            <TableHead>Image</TableHead>
            <TableHead>Command</TableHead>
            <TableHead>Fan-out</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {pipeline.stages.map((s) => (
            <TableRow key={s.name}>
              <TableCell>{s.name}</TableCell>
              <TableCell>{s.image}</TableCell>
              <TableCell>{s.command?.join(" ") ?? "—"}</TableCell>
              <TableCell>{s.fanOut ?? "—"}</TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>

      <h2 className="mb-2 font-semibold">Recent runs</h2>
      {pipeline.recentRuns.length === 0 ? (
        <p>No runs yet.</p>
      ) : (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Run</TableHead>
              <TableHead>State</TableHead>
              <TableHead>Started</TableHead>
              <TableHead>Finished</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {pipeline.recentRuns.map((r) => (
              <TableRow key={r.id}>
                <TableCell>
                  <Link to={`/runs/${r.id}`}>{r.id.slice(0, 8)}</Link>
                </TableCell>
                <TableCell>
                  <RunStateBadge state={r.state} />
                </TableCell>
                <TableCell>{formatTime(r.startedAt)}</TableCell>
                <TableCell>{formatTime(r.finishedAt)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
      <p className="mt-4 text-sm">
        <Link to={`/runs?${runsQuery}`}>All runs</Link>
      </p>
    </main>
  )
}
