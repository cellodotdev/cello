import { screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"
import { describe, expect, it, vi } from "vitest"

import { RunsPage } from "@/features/runs/runs-page"
import { mockFetch } from "@/test/fetch"
import { renderWithProviders } from "@/test/render"

function respondWith(body: unknown) {
  vi.spyOn(globalThis, "fetch").mockResolvedValue(
    new Response(JSON.stringify(body), {
      status: 200,
      headers: { "Content-Type": "application/json" },
    })
  )
}

describe("RunsPage", () => {
  it("lists runs", async () => {
    respondWith({
      runs: [
        {
          id: "r1",
          namespace: "cello-dev",
          pipeline: "product-discovery",
          state: "succeeded",
          stage: "extract-prices",
          stageIndex: 1,
          stageCount: 2,
          scheduledAt: "2026-12-05T12:03:00Z",
          startedAt: "2026-12-05T12:03:01Z",
          finishedAt: "2026-12-05T12:03:09Z",
        },
      ],
    })
    renderWithProviders(<RunsPage />)

    expect(
      await screen.findByRole("cell", { name: "cello-dev/product-discovery" })
    ).toBeTruthy()
    expect(
      screen.getByRole("cell", { name: "extract-prices (2/2)" })
    ).toBeTruthy()
    expect(screen.getByRole("cell", { name: "succeeded" })).toBeTruthy()
  })

  it("lists runs started through the API", async () => {
    respondWith({
      runs: [
        {
          id: "r2",
          namespace: "cello-dev",
          pipeline: "customer-email",
          state: "running",
          stage: "fetch-template",
          stageIndex: 0,
          stageCount: 2,
          startedAt: "2026-12-05T12:03:01Z",
        },
      ],
    })
    renderWithProviders(<RunsPage />)

    expect(
      await screen.findByRole("cell", { name: "cello-dev/customer-email" })
    ).toBeTruthy()
    expect(screen.queryByText("Invalid Date")).toBeNull()
  })

  it("shows a cancelled run", async () => {
    respondWith({
      runs: [
        {
          id: "r3",
          namespace: "cello-dev",
          pipeline: "customer-email",
          state: "cancelled",
          stage: "send-email",
          stageIndex: 1,
          stageCount: 2,
          startedAt: "2026-12-05T12:03:01Z",
          finishedAt: "2026-12-05T12:03:05Z",
        },
      ],
    })
    renderWithProviders(<RunsPage />)

    expect(await screen.findByRole("cell", { name: "cancelled" })).toBeTruthy()
  })

  it("shows an empty state", async () => {
    respondWith({ runs: [] })
    renderWithProviders(<RunsPage />)

    expect(await screen.findByText("No runs yet.")).toBeTruthy()
  })
  it("links each run to its detail page", async () => {
    respondWith({
      runs: [
        {
          id: "r1",
          namespace: "cello-dev",
          pipeline: "hello",
          state: "running",
          stage: "a",
          stageIndex: 0,
          stageCount: 1,
          startedAt: "2026-12-05T12:03:01Z",
        },
      ],
    })
    renderWithProviders(<RunsPage />)

    const link = await screen.findByRole("link", { name: "r1" })
    expect(link.getAttribute("href")).toBe("/runs/r1")
  })

  it("filters by the search parameters", async () => {
    const spy = mockFetch(() => ({ body: { runs: [] } }))
    renderWithProviders(<RunsPage />, {
      route: "/runs?namespace=cello-dev&pipeline=hello&state=failed",
    })

    expect(await screen.findByText("No runs yet.")).toBeTruthy()
    const url = String(spy.mock.calls[0]?.[0])
    expect(url).toContain("namespace=cello-dev")
    expect(url).toContain("pipeline=hello")
    expect(url).toContain("state=failed")
    expect(screen.getByText(/Filtered by cello-dev\/hello/)).toBeTruthy()
    expect(
      screen.getByRole("link", { name: "Clear" }).getAttribute("href")
    ).toBe("/runs")
    expect(
      (screen.getByRole("combobox", { name: "State" }) as HTMLSelectElement)
        .value
    ).toBe("failed")
  })

  it("requests another state when the select changes", async () => {
    const spy = mockFetch(() => ({ body: { runs: [] } }))
    renderWithProviders(<RunsPage />)
    await screen.findByText("No runs yet.")

    await userEvent.selectOptions(
      screen.getByRole("combobox", { name: "State" }),
      "cancelled"
    )

    await screen.findByText("No runs yet.")
    const urls = spy.mock.calls.map(([input]) => String(input))
    expect(urls.some((u) => u.includes("state=cancelled"))).toBe(true)
  })

  it("loads the next page with the cursor", async () => {
    const run = (id: string) => ({
      id,
      namespace: "cello-dev",
      pipeline: "hello",
      state: "succeeded",
      stage: "a",
      stageIndex: 0,
      stageCount: 1,
      startedAt: "2026-12-05T12:03:01Z",
    })
    const spy = mockFetch((url) =>
      url.includes("cursor=older")
        ? { body: { runs: [run("run-2")] } }
        : { body: { runs: [run("run-1")], nextCursor: "older" } }
    )
    renderWithProviders(<RunsPage />)

    await userEvent.click(
      await screen.findByRole("button", { name: "Load more" })
    )

    expect(await screen.findByRole("link", { name: "run-2" })).toBeTruthy()
    expect(screen.getByRole("link", { name: "run-1" })).toBeTruthy()
    const urls = spy.mock.calls.map(([input]) => String(input))
    expect(urls.some((u) => u.includes("/v1/runs?cursor=older"))).toBe(true)
    expect(screen.queryByRole("button", { name: "Load more" })).toBeNull()
  })
})
