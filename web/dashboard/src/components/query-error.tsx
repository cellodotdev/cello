import { ApiError } from "@/lib/api"

export function QueryError({ error }: { error: Error }) {
  if (error instanceof ApiError && error.status === 403) {
    return (
      <div role="alert">
        <p>Not permitted</p>
        <p>
          The signed-in ServiceAccount may not see this. Use one of this
          namespace, or one listed in AUTH_CLUSTER_PRINCIPALS.
        </p>
      </div>
    )
  }
  return <p role="alert">{error.message}</p>
}
