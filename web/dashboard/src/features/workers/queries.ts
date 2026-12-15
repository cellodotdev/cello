import { useQuery } from "@tanstack/react-query"

import { listWorkers } from "@/lib/api"

export function useWorkers(filters: { taskName?: string }) {
  return useQuery({
    queryKey: ["workers", filters],
    queryFn: ({ signal }) => listWorkers(filters, signal),
    refetchInterval: 5_000,
  })
}
