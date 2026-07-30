/** Centralized TanStack Query cache keys, so invalidation stays in sync with fetches. */
export const queryKeys = {
  jobs: ["jobs"] as const,
  job: (id: string) => ["jobs", id] as const,
  runs: (filters?: { job_id?: string; status?: string }) => ["runs", "list", filters ?? {}] as const,
  run: (id: string) => ["runs", id] as const,
  runItems: (id: string) => ["runs", id, "items"] as const,
  runVerify: (id: string) => ["runs", id, "verify"] as const,
};
