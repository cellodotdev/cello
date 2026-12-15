import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query"

import { getPipeline, listPipelines, triggerRun } from "@/lib/api"

export function usePipelines() {
  return useQuery({
    queryKey: ["pipelines"],
    queryFn: ({ signal }) => listPipelines(signal),
  })
}

export function usePipeline(namespace: string, name: string) {
  return useQuery({
    queryKey: ["pipeline", namespace, name],
    queryFn: ({ signal }) => getPipeline(namespace, name, signal),
  })
}

export function useTriggerRun(namespace: string, name: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ input, key }: { input: unknown; key: string }) =>
      triggerRun(namespace, name, input, key),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ["runs"] }),
  })
}
