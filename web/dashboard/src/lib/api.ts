import { getCredential, requireSignIn } from "@/lib/credential"

const ORCH = "/api/orchestrator"

export class ApiError extends Error {
  readonly status: number
  readonly code: string | undefined

  constructor(status: number, message: string, code?: string) {
    super(message)
    this.name = "ApiError"
    this.status = status
    this.code = code
  }
}

type ErrorDetail = { message: string; code: string | undefined }

async function errorDetail(res: Response): Promise<ErrorDetail> {
  const fallback = res.statusText || "Request failed"
  try {
    const body: unknown = await res.json()
    if (typeof body === "object" && body !== null) {
      const { error, code } = body as { error?: unknown; code?: unknown }
      return {
        message: typeof error === "string" ? error : fallback,
        code: typeof code === "string" ? code : undefined,
      }
    }
  } catch {
    // Body is not JSON; fall back to the status text.
  }
  return { message: fallback, code: undefined }
}

async function apiFetch<T>(url: string, init: RequestInit = {}): Promise<T> {
  const headers = new Headers(init.headers)
  if (init.body) headers.set("Content-Type", "application/json")
  const token = getCredential()
  if (token) headers.set("Authorization", `Bearer ${token}`)

  const res = await fetch(url, { ...init, headers })
  // A 401 for a token that was replaced meanwhile is stale; only the current token's rejection asks for sign-in.
  if (res.status === 401 && getCredential() === token) requireSignIn()
  if (!res.ok) {
    const { message, code } = await errorDetail(res)
    throw new ApiError(res.status, message, code)
  }
  if (res.status === 204) return undefined as T
  return res.json() as Promise<T>
}

/** Builds a query string from the defined values. */
function queryString(params: Record<string, string | undefined>): string {
  const query = new URLSearchParams()
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined) query.set(key, value)
  }
  const text = query.toString()
  return text === "" ? "" : `?${text}`
}

export type PipelineSummary = {
  namespace: string
  name: string
  generation: number
  stageCount: number
  observedAt: string
}

export type RunState = "running" | "succeeded" | "failed" | "cancelled"

export const runStates: readonly RunState[] = [
  "running",
  "succeeded",
  "failed",
  "cancelled",
]

export type Run = {
  id: string
  namespace: string
  pipeline: string
  state: RunState
  stage: string
  stageIndex: number
  stageCount: number
  error?: string
  failedTasks: number
  priority: number
  scheduledAt?: string
  startedAt: string
  finishedAt?: string
}

export type RunList = { runs: Run[]; nextCursor?: string }

export type RunFilters = {
  namespace?: string
  pipeline?: string
  state?: RunState
}

export type TaskState =
  "queued" | "assigned" | "succeeded" | "failed" | "cancelled"

export type RunStage = {
  index: number
  name: string
  total: number
  tasks: Record<TaskState, number>
}

export type RunDetail = Run & { stages: RunStage[] }

export type RunTask = {
  id: string
  name: string
  stageIndex: number
  batchIndex: number
  state: TaskState
  attempt: number
  workerId?: string
  assignedAt?: string
  finishedAt?: string
  error?: { message: string }
}

export type RunTaskList = { tasks: RunTask[]; nextCursor?: string }

export type Acceptance = {
  status: "True" | "False" | "Unknown"
  reason: string
  message: string
}

export type PipelineStage = {
  name: string
  image: string
  command?: string[]
  fanOut?: string
}

export type PipelineDetail = PipelineSummary & {
  schedule?: string
  nextRunAt?: string
  suspended: boolean
  accepted: Acceptance
  stages: PipelineStage[]
  recentRuns: Run[]
}

export type Queue = {
  taskName: string
  queued: number
  assigned: number
  oldestQueuedAgeSeconds: number
  workers: number
  capacity: number
}

export type Worker = {
  id: string
  name: string
  tasks: string[]
  capacity: number
  activeTasks: number
  available: boolean
  lifecycle: "long-running" | "single-task"
  draining: boolean
  registeredAt: string
  lastSeenAt: string
}

export function listPipelines(
  signal?: AbortSignal
): Promise<{ pipelines: PipelineSummary[] }> {
  return apiFetch(`${ORCH}/v1/pipelines`, { signal })
}

export function listRuns(
  filters: RunFilters,
  cursor: string | undefined,
  signal?: AbortSignal
): Promise<RunList> {
  return apiFetch(`${ORCH}/v1/runs${queryString({ ...filters, cursor })}`, {
    signal,
  })
}

export function getRun(
  runId: string,
  signal?: AbortSignal
): Promise<RunDetail> {
  return apiFetch(`${ORCH}/v1/runs/${encodeURIComponent(runId)}`, { signal })
}

export function listRunTasks(
  runId: string,
  cursor: string | undefined,
  signal?: AbortSignal
): Promise<RunTaskList> {
  return apiFetch(
    `${ORCH}/v1/runs/${encodeURIComponent(runId)}/tasks${queryString({ cursor })}`,
    { signal }
  )
}

export function getPipeline(
  namespace: string,
  name: string,
  signal?: AbortSignal
): Promise<PipelineDetail> {
  return apiFetch(
    `${ORCH}/v1/pipelines/${encodeURIComponent(namespace)}/${encodeURIComponent(name)}`,
    { signal }
  )
}

export function listQueues(signal?: AbortSignal): Promise<{ queues: Queue[] }> {
  return apiFetch(`${ORCH}/v1/queues`, { signal })
}

export function listWorkers(
  filters: { taskName?: string },
  signal?: AbortSignal
): Promise<{ workers: Worker[] }> {
  return apiFetch(`${ORCH}/v1/workers${queryString(filters)}`, { signal })
}

/** Starts a run. An undefined input sends no input; a repeat with the same key returns the existing run. */
export function triggerRun(
  namespace: string,
  name: string,
  input: unknown,
  idempotencyKey: string
): Promise<Run> {
  return apiFetch(
    `${ORCH}/v1/pipelines/${encodeURIComponent(namespace)}/${encodeURIComponent(name)}/runs`,
    {
      method: "POST",
      headers: { "Idempotency-Key": idempotencyKey },
      body: JSON.stringify(input === undefined ? {} : { input }),
    }
  )
}

export function cancelRun(runId: string): Promise<Run> {
  return apiFetch(`${ORCH}/v1/runs/${encodeURIComponent(runId)}/cancel`, {
    method: "POST",
  })
}

export function retryRun(runId: string): Promise<Run> {
  return apiFetch(`${ORCH}/v1/runs/${encodeURIComponent(runId)}/retry`, {
    method: "POST",
  })
}
