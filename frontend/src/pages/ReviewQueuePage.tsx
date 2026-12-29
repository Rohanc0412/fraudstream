import { useCallback, useRef, useState } from "react";

import type { DecisionEvent } from "@/api/decisions";
import { CasePanel } from "@/components/CasePanel";
import { DecisionTable } from "@/components/DecisionTable";
import { PageHeading } from "@/components/PageHeading";
import { Button } from "@/components/ui/Button";
import { useReviewQueue, useVerdict } from "@/hooks/useReviewQueue";

export function ReviewQueuePage() {
  const queue = useReviewQueue();
  const { judge, outcome } = useVerdict();
  const [openCase, setOpenCase] = useState<DecisionEvent | null>(null);
  const heading = useRef<HTMLHeadingElement>(null);
  const lastOpened = useRef("");

  const open = useCallback((decision: DecisionEvent) => {
    lastOpened.current = decision.trans_num;
    setOpenCase(decision);
  }, []);
  const close = () => {
    setOpenCase(null);
  };
  const cases = queue.data?.pages.flatMap((page) => page.items) ?? [];

  return (
    <>
      <PageHeading
        ref={heading}
        title="Review queue"
        note="Reviews and declines without a verdict, newest first."
      >
        <Button
          variant="outline"
          size="small"
          disabled={queue.isFetching}
          onClick={() => {
            void queue.refetch();
          }}
        >
          Refresh
        </Button>
      </PageHeading>

      <div role="status">
        {outcome?.isSaved ? (
          <p className="mb-group border-y border-rule py-snug">
            Marked as {outcome.label}:{" "}
            <span className="font-mono">{outcome.decision.trans_num}</span>
          </p>
        ) : null}
      </div>
      {outcome && !outcome.isSaved ? (
        <p role="alert" className="mb-group border-2 border-ink px-cell py-snug font-semibold">
          The verdict on <span className="font-mono">{outcome.decision.trans_num}</span> was not
          saved. The case is back in the queue.
        </p>
      ) : null}
      {queue.isError ? (
        <p role="alert" className="mb-group border-2 border-ink px-cell py-snug font-semibold">
          The queue cannot be read. Check that the API runs, then refresh.
        </p>
      ) : null}

      {cases.length > 0 ? (
        <DecisionTable label="Open cases" decisions={cases} onOpen={open} />
      ) : null}
      {queue.isPending ? <p className="border-t border-ink py-group">Reading the queue</p> : null}
      {queue.isSuccess && cases.length === 0 ? (
        <p className="border-t border-ink py-group">No open cases.</p>
      ) : null}
      {queue.hasNextPage ? (
        <div className="mt-group">
          <Button
            variant="outline"
            size="small"
            disabled={queue.isFetching}
            onClick={() => {
              void queue.fetchNextPage();
            }}
          >
            Older cases
          </Button>
        </div>
      ) : null}

      {openCase ? (
        <CasePanel
          decision={openCase}
          onClose={close}
          onJudge={(label) => {
            judge({ decision: openCase, label });
            close();
          }}
          onClosed={() => {
            (document.getElementById(lastOpened.current) ?? heading.current)?.focus();
          }}
        />
      ) : null}
    </>
  );
}
