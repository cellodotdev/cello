import { useState, type FormEvent } from "react"
import { useQueryClient } from "@tanstack/react-query"

import { signIn } from "@/lib/credential"

export function SignIn() {
  const queryClient = useQueryClient()
  const [token, setToken] = useState("")

  function submit(event: FormEvent) {
    event.preventDefault()
    if (token.trim() === "") return
    signIn(token)
    void queryClient.resetQueries()
  }

  return (
    <main className="p-6">
      <h1 className="mb-4 text-xl font-semibold">Sign in</h1>
      <p className="mb-4 max-w-xl text-sm">
        Paste a ServiceAccount token with audience cello, for example from{" "}
        <code className="font-mono">
          kubectl create token &lt;serviceaccount&gt; -n &lt;namespace&gt;
          --audience cello --duration 24h
        </code>
        .
      </p>
      <form className="max-w-xl space-y-2" onSubmit={submit}>
        <label htmlFor="service-account-token" className="block text-sm font-medium">
          ServiceAccount token
        </label>
        <textarea
          id="service-account-token"
          required
          rows={4}
          className="block w-full rounded-md border bg-background p-2 font-mono text-sm"
          value={token}
          onChange={(e) => setToken(e.target.value)}
        />
        <button
          type="submit"
          className="rounded-md border px-3 py-1 text-sm"
        >
          Sign in
        </button>
      </form>
    </main>
  )
}
