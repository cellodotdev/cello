import { Badge } from "@/components/ui/badge"
import type { RunState } from "@/lib/api"

const stateVariant = {
  running: "secondary",
  succeeded: "default",
  failed: "destructive",
  cancelled: "outline",
} as const satisfies Record<RunState, string>

export function RunStateBadge({ state }: { state: RunState }) {
  return <Badge variant={stateVariant[state]}>{state}</Badge>
}
