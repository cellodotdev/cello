import { screen } from "@testing-library/react"
import { describe, expect, it } from "vitest"

import App from "@/App"
import { mockFetch } from "@/test/fetch"
import { renderWithProviders } from "@/test/render"

describe("App", () => {
  it("links to every page from the navigation", async () => {
    mockFetch(() => ({ body: { pipelines: [] } }))
    renderWithProviders(<App />, { route: "/pipelines" })

    await screen.findByText("No pipelines yet.")
    const hrefs = Object.fromEntries(
      ["Pipelines", "Runs", "Queues", "Workers"].map((name) => [
        name,
        screen.getByRole("link", { name }).getAttribute("href"),
      ])
    )
    expect(hrefs).toEqual({
      Pipelines: "/pipelines",
      Runs: "/runs",
      Queues: "/queues",
      Workers: "/workers",
    })
  })
})
