import { useQuery } from "@tanstack/react-query"

import { listQueues } from "@/lib/api"

export function useQueues() {
  return useQuery({
    queryKey: ["queues"],
    queryFn: ({ signal }) => listQueues(signal),
    refetchInterval: 5_000,
  })
}
