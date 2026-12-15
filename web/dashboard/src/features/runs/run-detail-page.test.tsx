import { screen, within } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { Route, Routes } from "react-router"
import { describe, expect, it, vi } from "vitest"

import { RunDetailPage } from "@/features/runs/run-detail-page"
import type { RunDetail, RunState, RunTask } from "@/lib/api"
import { mockFetch } from "@/test/fetch"
import { renderWithProviders } from "@/test/render"

const run: RunDetail = {
  id: "r1",
  namespace: "cello-dev",
  pipeline: "customer-email",
  state: "failed",
  stage: "send-email",
  stageIndex: 1,
  stageCount: 3,
  error: "stage send-email: smtp down",
  failedTasks: 1,
  priority: 0,
  startedAt: "2026-12-05T12:00:00Z",
  finishedAt: "2026-12-05T12:00:09Z",
  stages: [
    {
      index: 0,
      name: "fetch-template",
      total: 1,
      tasks: { queued: 0, assigned: 0, succeeded: 1, failed: 0, cancelled: 0 },
    },
    {
      index: 1,
      name: "send-email",
      total: 4,
      tasks: { queued: 0, assigned: 0, succeeded: 3, failed: 1, cancelled: 0 },
    },
    {
      index: 2,
      name: "archive",
      total: 0,
      tasks: { queued: 0, assigned: 0, succeeded: 0, failed: 0, cancelled: 0 },
    },
  ],
}

const failedTask: RunTask = {
  id: "t1",
  name: "send-email",
  stageIndex: 1,
  batchIndex: 3,
  state: "failed",
  attempt: 2,
  workerId: "w-1",
  assignedAt: "2026-12-05T12:00:05Z",
  finishedAt: "2026-12-05T12:00:08Z",
  error: { message: "smtp down" },
}

function renderPage() {
  return renderWithProviders(
    <Routes>
      <Route path="runs/:runId" element={<RunDetailPage />} />
    </Routes>,
    { route: "/runs/r1" }
  )
}

describe("RunDetailPage", () => {
  it("shows the run, its stages and its tasks", async () => {
    mockFetch((url) =>
      url.includes("/tasks") ? { body: { tasks: [failedTask] } } : { body: run }
    )
    renderPage()

    expect(await screen.findByRole("heading", { name: "Run r1" })).toBeTruthy()
    expect(screen.getByText("cello-dev/customer-email")).toBeTruthy()
    expect(screen.getByText("Error: stage send-email: smtp down")).toBeTruthy()

    const stages = within(
      screen.getByRole("list", { name: "Stages" })
    ).getAllByRole("listitem")
    expect(stages).toHaveLength(3)
    expect(stages[0]?.textContent).toContain("fetch-template")
    expect(stages[0]?.textContent).toContain("done")
    expect(stages[0]?.textContent).toContain("1 succeeded · 1 total")
    // The current stage shows the run's state; the counts text also contains "failed", so match the status span exactly.
    expect(within(stages[1] as HTMLElement).getByText("failed")).toBeTruthy()
    expect(stages[1]?.textContent).toContain("3 succeeded · 1 failed · 4 total")
    expect(stages[2]?.textContent).toContain("pending")

    const row = (
      await screen.findByRole("cell", { name: "smtp down" })
    ).closest("tr")
    expect(row).not.toBeNull()
    const cells = within(row as HTMLElement)
      .getAllByRole("cell")
      .map((c) => c.textContent)
    expect(cells.slice(0, 5)).toEqual(["send-email", "3", "failed", "2", "w-1"])
  })

  it("says so when the run does not exist", async () => {
    mockFetch(() => ({
      status: 404,
      body: { code: "run_not_found", error: "run not found" },
    }))
    renderPage()

    expect(await screen.findByText("Run not found.")).toBeTruthy()
  })

  it("shows other errors as alerts", async () => {
    mockFetch(() => ({
      status: 500,
      body: { code: "internal", error: "internal error" },
    }))
    renderPage()

    expect((await screen.findByRole("alert")).textContent).toBe(
      "internal error"
    )
  })

  it("requests the next page of tasks with the cursor", async () => {
    const spy = mockFetch((url) => {
      if (!url.includes("/tasks")) return { body: run }
      return url.includes("cursor=next-page")
        ? { body: { tasks: [{ ...failedTask, id: "t2", batchIndex: 4 }] } }
        : { body: { tasks: [failedTask], nextCursor: "next-page" } }
    })
    renderPage()

    await userEvent.click(
      await screen.findByRole("button", { name: "Load more tasks" })
    )

    expect(
      await screen.findAllByRole("cell", { name: "smtp down" })
    ).toHaveLength(2)
    const urls = spy.mock.calls.map(([input]) => String(input))
    expect(
      urls.some((u) => u.includes("/v1/runs/r1/tasks?cursor=next-page"))
    ).toBe(true)
    expect(screen.queryByRole("button", { name: "Load more tasks" })).toBeNull()
  })
})

describe("run actions", () => {
  function serveRun(state: RunState, onPost?: (url: string) => void) {
    return mockFetch((url, init) => {
      if (init?.method === "POST") {
        onPost?.(url)
        return { body: { ...run, state: "cancelled" } }
      }
      return url.includes("/tasks")
        ? { body: { tasks: [] } }
        : { body: { ...run, state } }
    })
  }

  it.each([
    ["running", ["Cancel run"]],
    ["failed", ["Retry run"]],
    ["succeeded", []],
    ["cancelled", []],
  ] as const)("offers %s runs %j", async (state, offered) => {
    serveRun(state)
    renderPage()

    await screen.findByRole("heading", { name: "Run r1" })
    for (const name of ["Cancel run", "Retry run"]) {
      expect(screen.queryByRole("button", { name }) !== null).toBe(
        offered.some((o) => o === name)
      )
    }
  })

  it("cancels a running run", async () => {
    const posted: string[] = []
    serveRun("running", (url) => posted.push(url))
    renderPage()

    await userEvent.click(
      await screen.findByRole("button", { name: "Cancel run" })
    )

    await vi.waitFor(() =>
      expect(posted).toEqual(["/api/orchestrator/v1/runs/r1/cancel"])
    )
  })

  it("retries a failed run", async () => {
    const posted: string[] = []
    serveRun("failed", (url) => posted.push(url))
    renderPage()

    await userEvent.click(
      await screen.findByRole("button", { name: "Retry run" })
    )

    await vi.waitFor(() =>
      expect(posted).toEqual(["/api/orchestrator/v1/runs/r1/retry"])
    )
  })

  it("shows why a cancel was refused", async () => {
    mockFetch((url, init) => {
      if (init?.method === "POST") {
        return {
          status: 409,
          body: {
            code: "run_not_failed",
            error: "only failed runs can be retried",
          },
        }
      }
      return url.includes("/tasks")
        ? { body: { tasks: [] } }
        : { body: { ...run, state: "running" } }
    })
    renderPage()

    await userEvent.click(
      await screen.findByRole("button", { name: "Cancel run" })
    )

    expect((await screen.findByRole("alert")).textContent).toBe(
      "only failed runs can be retried"
    )
  })
})
