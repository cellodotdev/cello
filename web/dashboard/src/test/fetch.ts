import { vi } from "vitest"

type Reply = { status?: number; body: unknown }

/** Replaces fetch with a handler that answers by URL and request; returns the spy to inspect calls. */
export function mockFetch(handler: (url: string, init?: RequestInit) => Reply) {
  return vi.spyOn(globalThis, "fetch").mockImplementation((input, init) => {
    const url =
      typeof input === "string"
        ? input
        : input instanceof URL
          ? input.toString()
          : input.url
    const { status = 200, body } = handler(url, init)
    return Promise.resolve(
      new Response(JSON.stringify(body), {
        status,
        headers: { "Content-Type": "application/json" },
      })
    )
  })
}
