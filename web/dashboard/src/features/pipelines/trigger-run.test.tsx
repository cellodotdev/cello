import { screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { describe, expect, it } from "vitest"

import App from "@/App"
import type { PipelineDetail, RunDetail } from "@/lib/api"
import { mockFetch } from "@/test/fetch"
import { renderWithProviders } from "@/test/render"

const pipeline: PipelineDetail = {
  namespace: "cello-dev",
  name: "customer-email",
  generation: 1,
  stageCount: 1,
  observedAt: "2026-12-05T11:00:00Z",
  suspended: false,
  accepted: { status: "True", reason: "Recorded", message: "ok" },
  stages: [{ name: "fetch-template", image: "x" }],
  recentRuns: [],
}

const started: RunDetail = {
  id: "r9",
  namespace: "cello-dev",
  pipeline: "customer-email",
  state: "running",
  stage: "fetch-template",
  stageIndex: 0,
  stageCount: 1,
  failedTasks: 0,
  priority: 0,
  startedAt: "2026-12-05T12:00:00Z",
  stages: [
    {
      index: 0,
      name: "fetch-template",
      total: 0,
      tasks: { queued: 0, assigned: 0, succeeded: 0, failed: 0, cancelled: 0 },
    },
  ],
}

function serve(detail: PipelineDetail) {
  return mockFetch((url, init) => {
    if (init?.method === "POST") return { status: 201, body: started }
    if (url.endsWith("/v1/pipelines/cello-dev/customer-email")) {
      return { body: detail }
    }
    if (url.includes("/v1/runs/r9/tasks")) return { body: { tasks: [] } }
    if (url.includes("/v1/runs/r9")) return { body: started }
    return { body: { runs: [] } }
  })
}

function renderPipeline() {
  return renderWithProviders(<App />, {
    route: "/pipelines/cello-dev/customer-email",
  })
}

function posts(spy: ReturnType<typeof serve>) {
  return spy.mock.calls.filter(([, init]) => init?.method === "POST")
}

describe("triggering a run", () => {
  it("sends the input with an idempotency key and opens the new run", async () => {
    const spy = serve(pipeline)
    renderPipeline()

    await userEvent.click(await screen.findByLabelText("Input (JSON)"))
    await userEvent.paste('{"template":"welcome","email":"ada@example.com"}')
    await userEvent.click(screen.getByRole("button", { name: "Trigger run" }))

    expect(await screen.findByRole("heading", { name: "Run r9" })).toBeTruthy()
    const [[url, init]] = posts(spy)
    expect(String(url)).toBe(
      "/api/orchestrator/v1/pipelines/cello-dev/customer-email/runs"
    )
    expect(init?.body).toBe(
      '{"input":{"template":"welcome","email":"ada@example.com"}}'
    )
    expect(new Headers(init?.headers).get("Idempotency-Key")).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/
    )
  })

  it("sends no input when the field is empty", async () => {
    const spy = serve(pipeline)
    renderPipeline()

    await userEvent.click(
      await screen.findByRole("button", { name: "Trigger run" })
    )

    await screen.findByRole("heading", { name: "Run r9" })
    expect(posts(spy)[0]?.[1]?.body).toBe("{}")
  })

  it("rejects input that is not JSON without calling the API", async () => {
    const spy = serve(pipeline)
    renderPipeline()

    await userEvent.click(await screen.findByLabelText("Input (JSON)"))
    await userEvent.paste("{")
    await userEvent.click(screen.getByRole("button", { name: "Trigger run" }))

    expect((await screen.findByRole("alert")).textContent).toBe(
      "Input must be valid JSON."
    )
    expect(posts(spy)).toHaveLength(0)
  })

  it("shows the API's reason when the trigger is refused", async () => {
    mockFetch((_url, init) =>
      init?.method === "POST"
        ? {
            status: 409,
            body: {
              code: "pipeline_suspended",
              error: "pipeline is suspended",
            },
          }
        : { body: pipeline }
    )
    renderPipeline()

    await userEvent.click(
      await screen.findByRole("button", { name: "Trigger run" })
    )

    expect((await screen.findByRole("alert")).textContent).toBe(
      "pipeline is suspended"
    )
  })

  it("disables the form of a suspended pipeline", async () => {
    serve({ ...pipeline, suspended: true })
    renderPipeline()

    const button = await screen.findByRole("button", { name: "Trigger run" })
    // The fieldset disables its controls; the button itself carries no disabled attribute.
    expect(button.matches(":disabled")).toBe(true)
    expect(screen.getByText("Suspended")).toBeTruthy()
    expect(
      screen.getByText("Pipeline is suspended; runs cannot be triggered.")
    ).toBeTruthy()
  })
})
