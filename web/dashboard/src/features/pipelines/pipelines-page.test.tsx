import { screen } from "@testing-library/react"
import { describe, expect, it, vi } from "vitest"

import { PipelinesPage } from "@/features/pipelines/pipelines-page"
import { renderWithProviders } from "@/test/render"

function respondWith(body: unknown) {
  vi.spyOn(globalThis, "fetch").mockResolvedValue(
    new Response(JSON.stringify(body), {
      status: 200,
      headers: { "Content-Type": "application/json" },
    })
  )
}

describe("PipelinesPage", () => {
  it("lists pipelines", async () => {
    respondWith({
      pipelines: [
        {
          namespace: "cello-dev",
          name: "hello",
          generation: 1,
          stageCount: 2,
          observedAt: "2026-12-02T10:30:00Z",
        },
      ],
    })
    renderWithProviders(<PipelinesPage />)

    expect(await screen.findByRole("cell", { name: "hello" })).toBeTruthy()
    expect(screen.getByRole("cell", { name: "2" })).toBeTruthy()
    expect(
      screen
        .getByRole("link", { name: "Runs of cello-dev/hello" })
        .getAttribute("href")
    ).toBe("/runs?namespace=cello-dev&pipeline=hello")
  })

  it("shows an empty state", async () => {
    respondWith({ pipelines: [] })
    renderWithProviders(<PipelinesPage />)

    expect(await screen.findByText("No pipelines yet.")).toBeTruthy()
  })
})
