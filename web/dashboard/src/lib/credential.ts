import { useSyncExternalStore } from "react"

// The ServiceAccount token lives in sessionStorage only (ADR-0014): it leaves
// with the tab and is never written to localStorage or a cookie.
const TOKEN_KEY = "cello.credential"
const SIGN_IN_REQUIRED_KEY = "cello.signInRequired"

const listeners = new Set<() => void>()

function notify() {
  for (const listener of listeners) listener()
}

/** Returns the signed-in token, or null when none is held. */
export function getCredential(): string | null {
  return sessionStorage.getItem(TOKEN_KEY) || null
}

/** Stores the token and clears any pending sign-in request. */
export function signIn(token: string) {
  sessionStorage.setItem(TOKEN_KEY, token.trim())
  sessionStorage.removeItem(SIGN_IN_REQUIRED_KEY)
  notify()
}

/** Forgets the token and asks for a sign-in. */
export function signOut() {
  sessionStorage.removeItem(TOKEN_KEY)
  sessionStorage.setItem(SIGN_IN_REQUIRED_KEY, "1")
  notify()
}

/** Called when the orchestrator answers 401: the token is unusable, so ask for a new one. */
export function requireSignIn() {
  sessionStorage.removeItem(TOKEN_KEY)
  sessionStorage.setItem(SIGN_IN_REQUIRED_KEY, "1")
  notify()
}

export function subscribe(listener: () => void): () => void {
  listeners.add(listener)
  return () => {
    listeners.delete(listener)
  }
}

export function useSignInRequired(): boolean {
  return useSyncExternalStore(
    subscribe,
    () => sessionStorage.getItem(SIGN_IN_REQUIRED_KEY) === "1"
  )
}

export function useCredential(): string | null {
  return useSyncExternalStore(subscribe, getCredential)
}
