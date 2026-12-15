import { screen, within } from "@testing-library/react"
import { describe, expect, it } from "vitest"

import { WorkersPage } from "@/features/workers/workers-page"
import type { Worker } from "@/lib/api"
import { mockFetch } from "@/test/fetch"
import { renderWithProviders } from "@/test/render"

const worker: Worker = {
  id: "w1",
  name: "pod-1",
  tasks: ["extract", "load"],
  capacity: 2,
  activeTasks: 1,
  available: true,
  lifecycle: "long-running",
  draining: false,
  registeredAt: "2026-12-05T12:00:00Z",
  lastSeenAt: "2026-12-05T12:05:00Z",
}

describe("WorkersPage", () => {
  it("shows lifecycle, load, status and last seen", async () => {
    mockFetch(() => ({
      body: {
        workers: [
          worker,
          {
            ...worker,
            id: "w2",
            name: "pod-2",
            activeTasks: 2,
            available: false,
            lifecycle: "single-task",
          },
          {
            ...worker,
            id: "w3",
            name: "pod-3",
            draining: true,
            available: false,
          },
        ],
      },
    }))
    renderWithProviders(<WorkersPage />)

    const row = (await screen.findByRole("cell", { name: "pod-1" })).closest(
      "tr"
    ) as HTMLElement
    const cells = within(row)
      .getAllByRole("cell")
      .map((c) => c.textContent)
    expect(cells.slice(0, 5)).toEqual([
      "pod-1",
      "extract, load",
      "long-running",
      "1/2",
      "available",
    ])
    expect(cells[5]).toBe(new Date(worker.registeredAt).toLocaleString())
    expect(cells[6]).toBe(new Date(worker.lastSeenAt).toLocaleString())

    const busy = screen
      .getByRole("cell", { name: "pod-2" })
      .closest("tr") as HTMLElement
    expect(within(busy).getByRole("cell", { name: "busy" })).toBeTruthy()
    expect(within(busy).getByRole("cell", { name: "single-task" })).toBeTruthy()
    const draining = screen
      .getByRole("cell", { name: "pod-3" })
      .closest("tr") as HTMLElement
    expect(
      within(draining).getByRole("cell", { name: "draining" })
    ).toBeTruthy()
  })

  it("passes the taskName search parameter to the API", async () => {
    const spy = mockFetch(() => ({ body: { workers: [worker] } }))
    renderWithProviders(<WorkersPage />, { route: "/workers?taskName=extract" })

    await screen.findByRole("cell", { name: "pod-1" })
    expect(spy.mock.calls[0]?.[0]).toBe(
      "/api/orchestrator/v1/workers?taskName=extract"
    )
  })

  it("shows an empty state", async () => {
    mockFetch(() => ({ body: { workers: [] } }))
    renderWithProviders(<WorkersPage />)

    expect(await screen.findByText("No workers registered.")).toBeTruthy()
  })
})
