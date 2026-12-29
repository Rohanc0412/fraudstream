import { useState } from "react";

import type { DecisionEvent, StreamState } from "@/api/decisions";
import { DecisionTable } from "@/components/DecisionTable";
import { PageHeading } from "@/components/PageHeading";
import { Button } from "@/components/ui/Button";
import { useDecisionStream } from "@/hooks/useDecisionStream";

const STATE_TEXT: Record<StreamState, string> = {
  connecting: "Connecting to the decision stream.",
  open: "Every decision as it is made, newest first.",
  lost: "The connection is lost. Trying again.",
};

export function LiveFeedPage() {
  const { decisions, state } = useDecisionStream();
  const [held, setHeld] = useState<DecisionEvent[] | null>(null);
  const shown = held ?? decisions;

  return (
    <>
      <PageHeading
        title="Live feed"
        note={<span role="status">{held ? "Held. New decisions wait." : STATE_TEXT[state]}</span>}
      >
        <Button
          variant="outline"
          size="small"
          onClick={() => {
            setHeld(held ? null : decisions);
          }}
        >
          {held ? "Resume" : "Hold"}
        </Button>
      </PageHeading>
      {shown.length === 0 ? (
        <p className="border-t border-ink py-group">
          No decision since this page was opened. They appear here while transactions are replayed.
        </p>
      ) : (
        <DecisionTable label="Live decisions" decisions={shown} />
      )}
    </>
  );
}
