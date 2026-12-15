import { describe, expect, it } from "vitest"
import { screen } from "@testing-library/react"
import userEvent from "@testing-library/user-event"

import App from "@/App"
import { PipelinesPage } from "@/features/pipelines/pipelines-page"
import { RunsPage } from "@/features/runs/runs-page"
import { signIn } from "@/lib/credential"
import { mockFetch } from "@/test/fetch"
import { renderWithProviders } from "@/test/render"

const unauthenticated = {
  status: 401,
  body: { code: "unauthenticated", error: "credential rejected" },
}

const run = {
  id: "11111111-1111-1111-1111-111111111111",
  namespace: "cello-dev",
  pipeline: "hello",
  state: "succeeded",
  stage: "greet",
  stageIndex: 0,
  stageCount: 1,
  scheduledAt: "2024-01-01T00:00:00Z",
  startedAt: "2024-01-01T00:00:01Z",
  finishedAt: "2024-01-01T00:00:02Z",
}

describe("unauthenticated orchestrator responses", () => {
  it.each(["/runs", "/pipelines"])("shows sign-in on 401 at %s", async (route) => {
    mockFetch(() => unauthenticated)

    renderWithProviders(<App />, { route })

    await screen.findByRole("heading", { name: "Sign in" })
    expect(screen.queryAllByRole("row")).toHaveLength(0)
  })

  it("shows the forbidden message on 403 without asking to sign in", async () => {
    mockFetch(() => ({
      status: 403,
      body: { code: "forbidden", error: "the credential may not see this" },
    }))

    renderWithProviders(<App />, { route: "/runs" })

    await screen.findByText("Not permitted")
    expect(screen.queryByRole("heading", { name: "Sign in" })).toBeNull()
    expect(screen.queryAllByRole("row")).toHaveLength(0)
  })
})

describe("bearer credential", () => {
  it("sends the signed-in token on every request", async () => {
    signIn("tok-123")
    const fetchSpy = mockFetch(() => ({ body: { pipelines: [], runs: [] } }))

    renderWithProviders(
      <>
        <PipelinesPage />
        <RunsPage />
      </>
    )

    await screen.findByText("No pipelines yet.")
    await screen.findByText("No runs yet.")
    expect(fetchSpy.mock.calls.length).toBeGreaterThan(0)
    for (const [, init] of fetchSpy.mock.calls) {
      expect(new Headers(init?.headers).get("Authorization")).toBe("Bearer tok-123")
    }
  })

  it("retries with the typed token after a 401", async () => {
    mockFetch((_url, init) => {
      const authorization = new Headers(init?.headers).get("Authorization")
      if (authorization === "Bearer tok-456") return { body: { runs: [run] } }
      return unauthenticated
    })

    renderWithProviders(<App />, { route: "/runs" })

    const user = userEvent.setup()
    await user.type(await screen.findByLabelText("ServiceAccount token"), "tok-456")
    await user.click(screen.getByRole("button", { name: "Sign in" }))

    await screen.findByText("cello-dev/hello")
    expect(screen.queryByRole("heading", { name: "Sign in" })).toBeNull()
  })
})
