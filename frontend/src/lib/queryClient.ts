/** Create the cache of server state and notice when the session has ended. */
import { MutationCache, QueryCache, QueryClient } from "@tanstack/react-query";

import { isUnauthorized } from "@/api/apiRequest";

const MAX_RETRIES = 2;

export function createQueryClient(onSessionEnd: () => void): QueryClient {
  const onError = (error: Error) => {
    if (isUnauthorized(error)) {
      onSessionEnd();
    }
  };
  return new QueryClient({
    queryCache: new QueryCache({ onError }),
    mutationCache: new MutationCache({ onError }),
    defaultOptions: {
      queries: {
        // The API runs on this machine, so it can be reached without a network.
        networkMode: "always",
        retry: (failures, error) => !isUnauthorized(error) && failures < MAX_RETRIES,
      },
      mutations: { networkMode: "always" },
    },
  });
}
