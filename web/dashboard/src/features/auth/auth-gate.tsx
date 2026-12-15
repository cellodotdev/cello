import type { ReactNode } from "react"

import { SignIn } from "@/features/auth/sign-in"
import { useSignInRequired } from "@/lib/credential"

/** Shows the sign-in page in place of the routes while the orchestrator has rejected the credential. */
export function AuthGate({ children }: { children: ReactNode }) {
  const signInRequired = useSignInRequired()
  return signInRequired ? <SignIn /> : children
}
