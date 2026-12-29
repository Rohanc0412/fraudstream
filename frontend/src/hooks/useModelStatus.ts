import { useQuery } from "@tanstack/react-query";

import { fetchModelStatus } from "@/api/modelStatus";

const POLL_MS = 5_000;

export function useModelStatus() {
  return useQuery({
    queryKey: ["model-status"],
    queryFn: ({ signal }) => fetchModelStatus(signal),
    refetchInterval: POLL_MS,
    // The next poll is the retry.
    retry: false,
  });
}
