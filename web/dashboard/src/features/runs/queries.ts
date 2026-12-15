import {
  useInfiniteQuery,
  useMutation,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query"

import {
  cancelRun,
  getRun,
  listRuns,
  listRunTasks,
  retryRun,
  type RunFilters,
} from "@/lib/api"

const REFRESH_MS = 5_000

export function useRuns(filters: RunFilters) {
  return useInfiniteQuery({
    queryKey: ["runs", filters],
    queryFn: ({ pageParam, signal }) => listRuns(filters, pageParam, signal),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.nextCursor,
    refetchInterval: REFRESH_MS,
  })
}

export function useRun(runId: string) {
  return useQuery({
    queryKey: ["run", runId],
    queryFn: ({ signal }) => getRun(runId, signal),
    refetchInterval: (query) =>
      query.state.data?.state === "running" ? REFRESH_MS : false,
  })
}

/** Pages through the tasks of a run; `live` keeps the loaded pages fresh while the run is running. */
export function useRunTasks(runId: string, live: boolean) {
  return useInfiniteQuery({
    queryKey: ["run", runId, "tasks"],
    queryFn: ({ pageParam, signal }) => listRunTasks(runId, pageParam, signal),
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (last) => last.nextCursor,
    refetchInterval: live ? REFRESH_MS : false,
  })
}

/** Runs a state change of one run and refreshes the run, its tasks and the run lists. */
function useRunAction(
  runId: string,
  action: (runId: string) => Promise<unknown>
) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: () => action(runId),
    onSuccess: () =>
      Promise.all([
        queryClient.invalidateQueries({ queryKey: ["run", runId] }),
        queryClient.invalidateQueries({ queryKey: ["runs"] }),
      ]),
  })
}

export function useCancelRun(runId: string) {
  return useRunAction(runId, cancelRun)
}

export function useRetryRun(runId: string) {
  return useRunAction(runId, retryRun)
}
