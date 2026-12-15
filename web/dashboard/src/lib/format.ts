/** Formats an RFC 3339 timestamp for display; absent is a dash. */
export function formatTime(value: string | undefined): string {
  return value ? new Date(value).toLocaleString() : "—"
}
