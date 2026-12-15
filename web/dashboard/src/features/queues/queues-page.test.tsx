import { screen, within } from "@testing-library/react"
import { describe, expect, it } from "vitest"

import { QueuesPage } from "@/features/queues/queues-page"
import { mockFetch } from "@/test/fetch"
import { renderWithProviders } from "@/test/render"

describe("QueuesPage", () => {
  it("shows one row per task name", async () => {
    mockFetch(() => ({
      body: {
        queues: [
          {
            taskName: "enrich",
            queued: 3,
            assigned: 1,
            oldestQueuedAgeSeconds: 184,
            workers: 2,
            capacity: 4,
          },
          {
            taskName: "send-email",
            queued: 7,
            assigned: 0,
            oldestQueuedAgeSeconds: 7500,
            workers: 0,
            capacity: 0,
          },
          {
            taskName: "idle",
            queued: 0,
            assigned: 0,
            oldestQueuedAgeSeconds: 0,
            workers: 1,
            capacity: 1,
          },
        ],
      },
    }))
    renderWithProviders(<QueuesPage />)

    const enrich = (
      await screen.findByRole("link", { name: "enrich" })
    ).closest("tr") as HTMLElement
    expect(
      within(enrich)
        .getAllByRole("cell")
        .slice(1, 6)
        .map((c) => c.textContent)
    ).toEqual(["3", "1", "3m 4s", "2", "4"])
    expect(within(enrich).queryByText("No workers")).toBeNull()
    expect(
      screen.getByRole("link", { name: "enrich" }).getAttribute("href")
    ).toBe("/workers?taskName=enrich")

    const send = screen
      .getByRole("link", { name: "send-email" })
      .closest("tr") as HTMLElement
    expect(within(send).getByText("No workers")).toBeTruthy()
    expect(within(send).getAllByRole("cell")[3]?.textContent).toBe("2h 5m")

    const idle = screen
      .getByRole("link", { name: "idle" })
      .closest("tr") as HTMLElement
    expect(within(idle).getByText("No open tasks")).toBeTruthy()
    expect(within(idle).getAllByRole("cell")[3]?.textContent).toBe("—")
  })

  it("shows an empty state", async () => {
    mockFetch(() => ({ body: { queues: [] } }))
    renderWithProviders(<QueuesPage />)

    expect(await screen.findByText("No queues yet.")).toBeTruthy()
  })
})
