import { skipToken, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";

import { type DecisionEvent, openDecisionStream, type StreamState } from "@/api/decisions";
import { addToFeed } from "@/lib/decisionLists";

const FEED_KEY = ["decisions", "live"];
// A replay sends 100 decisions a second or more; drawing each one alone would block the page.
const DRAW_EVERY_MS = 250;
const NO_DECISIONS: DecisionEvent[] = [];

interface DecisionStream {
  decisions: DecisionEvent[];
  state: StreamState;
}

/** Listen to the decision stream while the component is shown. The rows stay in the query cache. */
export function useDecisionStream(): DecisionStream {
  const queryClient = useQueryClient();
  const [state, setState] = useState<StreamState>("connecting");
  const { data = NO_DECISIONS } = useQuery<DecisionEvent[]>({
    queryKey: FEED_KEY,
    queryFn: skipToken,
    staleTime: Infinity,
  });

  useEffect(() => {
    let arrived: DecisionEvent[] = [];
    const closeStream = openDecisionStream({
      onDecision: (decision) => arrived.push(decision),
      onStateChange: setState,
    });
    const timer = setInterval(() => {
      if (arrived.length === 0) {
        return;
      }
      const batch = arrived;
      arrived = [];
      queryClient.setQueryData<DecisionEvent[]>(FEED_KEY, (shown = []) => addToFeed(shown, batch));
    }, DRAW_EVERY_MS);
    return () => {
      clearInterval(timer);
      closeStream();
    };
  }, [queryClient]);

  return { decisions: data, state };
}
