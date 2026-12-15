import { screen, within } from "@testing-library/react"
import { Route, Routes } from "react-router"
import { describe, expect, it } from "vitest"

import { PipelineDetailPage } from "@/features/pipelines/pipeline-detail-page"
import type { PipelineDetail } from "@/lib/api"
import { mockFetch } from "@/test/fetch"
import { renderWithProviders } from "@/test/render"

const pipeline: PipelineDetail = {
  namespace: "cello-dev",
  name: "product-discovery",
  generation: 2,
  stageCount: 2,
  observedAt: "2026-12-05T11:00:00Z",
  schedule: "*/3 * * * *",
  nextRunAt: "2026-12-05T12:03:00Z",
  suspended: false,
  accepted: {
    status: "True",
    reason: "Recorded",
    message: "pipeline recorded by the orchestrator",
  },
  stages: [
    {
      name: "fetch-products",
      image: "example/pd:1",
      command: ["fetch-products", "--all"],
    },
    { name: "extract-prices", image: "example/pd:1", fanOut: "PerItem" },
  ],
  recentRuns: [
    {
      id: "01990000-0000-7000-8000-000000000000",
      namespace: "cello-dev",
      pipeline: "product-discovery",
      state: "succeeded",
      stage: "extract-prices",
      stageIndex: 1,
      stageCount: 2,
      failedTasks: 0,
      priority: 0,
      startedAt: "2026-12-05T12:00:01Z",
      finishedAt: "2026-12-05T12:00:11Z",
    },
  ],
}

function renderPage() {
  return renderWithProviders(
    <Routes>
      <Route
        path="pipelines/:namespace/:name"
        element={<PipelineDetailPage />}
      />
    </Routes>,
    { route: "/pipelines/cello-dev/product-discovery" }
  )
}

describe("PipelineDetailPage", () => {
  it("shows the schedule, acceptance, stages and recent runs", async () => {
    const spy = mockFetch(() => ({ body: pipeline }))
    renderPage()

    expect(
      await screen.findByRole("heading", {
        name: "cello-dev/product-discovery",
      })
    ).toBeTruthy()
    expect(spy.mock.calls[0]?.[0]).toBe(
      "/api/orchestrator/v1/pipelines/cello-dev/product-discovery"
    )
    expect(screen.getByText("*/3 * * * *")).toBeTruthy()
    expect(screen.getByText("Next run").nextElementSibling?.textContent).toBe(
      new Date("2026-12-05T12:03:00Z").toLocaleString()
    )
    expect(screen.getByText("True")).toBeTruthy()
    expect(screen.queryByText("Suspended")).toBeNull()
    expect(
      screen.getByRole("cell", { name: "fetch-products --all" })
    ).toBeTruthy()
    expect(screen.getByRole("cell", { name: "PerItem" })).toBeTruthy()

    const link = screen.getByRole("link", { name: "01990000" })
    expect(link.getAttribute("href")).toBe(
      "/runs/01990000-0000-7000-8000-000000000000"
    )
    expect(
      within(link.closest("tr") as HTMLElement).getByText("succeeded")
    ).toBeTruthy()
    expect(
      screen.getByRole("link", { name: "All runs" }).getAttribute("href")
    ).toBe("/runs?namespace=cello-dev&pipeline=product-discovery")
  })

  it("marks a suspended pipeline without a schedule, and says why it was not accepted", async () => {
    const { schedule, nextRunAt, ...rest } = pipeline
    void schedule
    void nextRunAt
    mockFetch(() => ({
      body: {
        ...rest,
        suspended: true,
        recentRuns: [],
        accepted: {
          status: "False",
          reason: "InvalidSchedule",
          message: "bad cron",
        },
      },
    }))
    renderPage()

    expect(await screen.findByText("Suspended")).toBeTruthy()
    expect(screen.getByText("None")).toBeTruthy()
    expect(screen.getByText("Next run").nextElementSibling?.textContent).toBe(
      "—"
    )
    expect(screen.getByText("False (InvalidSchedule: bad cron)")).toBeTruthy()
    expect(screen.getByText("No runs yet.")).toBeTruthy()
  })

  it("says so when the pipeline does not exist", async () => {
    mockFetch(() => ({
      status: 404,
      body: { code: "pipeline_not_found", error: "pipeline not found" },
    }))
    renderPage()

    expect(await screen.findByText("Pipeline not found.")).toBeTruthy()
  })
})
