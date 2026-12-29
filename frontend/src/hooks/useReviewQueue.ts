import { useInfiniteQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";

import { type DecisionEvent, fetchQueuePage } from "@/api/decisions";
import { type Label, storeLabel } from "@/api/labels";
import { type QueueData, removeFromQueue, restoreToQueue } from "@/lib/decisionLists";

const QUEUE_KEY = ["queue"];
const VERDICT_KEY = ["verdict"];

interface Verdict {
  decision: DecisionEvent;
  label: Label;
}

interface VerdictOutcome extends Verdict {
  isSaved: boolean;
}

/** Read the open cases, page by page. */
export function useReviewQueue() {
  return useInfiniteQuery({
    queryKey: QUEUE_KEY,
    queryFn: ({ pageParam, signal }) => fetchQueuePage(pageParam, signal),
    initialPageParam: null as string | null,
    getNextPageParam: (page) => page.next_before,
  });
}

/** Judge cases. A case leaves the queue at once and comes back if its verdict is not saved. */
export function useVerdict() {
  const queryClient = useQueryClient();
  const [outcome, setOutcome] = useState<VerdictOutcome | null>(null);
  const updateQueue = (change: (data: QueueData) => QueueData) => {
    queryClient.setQueryData<QueueData>(QUEUE_KEY, (data) => data && change(data));
  };

  const { mutate } = useMutation({
    mutationKey: VERDICT_KEY,
    mutationFn: ({ decision, label }: Verdict) => storeLabel(decision.trans_num, label),
    onMutate: async ({ decision }) => {
      setOutcome(null);
      // An answer that is on its way still has the case and would show it again.
      await queryClient.cancelQueries({ queryKey: QUEUE_KEY });
      updateQueue((data) => removeFromQueue(data, decision.trans_num));
    },
    onSuccess: (_answer, verdict) => {
      setOutcome({ ...verdict, isSaved: true });
    },
    onError: (_error, verdict) => {
      updateQueue((data) => restoreToQueue(data, verdict.decision));
      setOutcome({ ...verdict, isSaved: false });
    },
    onSettled: () => {
      // Only after the last verdict: an earlier answer could still have the cases of the others.
      if (queryClient.isMutating({ mutationKey: VERDICT_KEY }) === 1) {
        void queryClient.invalidateQueries({ queryKey: QUEUE_KEY });
      }
    },
  });
  return { judge: mutate, outcome };
}
