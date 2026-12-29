import { memo } from "react";

import type { DecisionEvent } from "@/api/decisions";
import { DecisionStamp } from "@/components/DecisionStamp";
import { Cell, HeadCell, Table } from "@/components/ui/Table";
import { formatAmount, formatScore, formatText, formatTime } from "@/lib/format";

interface DecisionTableProps {
  label: string;
  decisions: DecisionEvent[];
  /** Makes each row open its case. */
  onOpen?: (decision: DecisionEvent) => void;
}

/** Decisions as ledger lines. The live feed and the review queue have the same columns. */
export function DecisionTable({ label, decisions, onOpen }: DecisionTableProps) {
  return (
    <Table label={label}>
      <thead>
        <tr>
          <HeadCell>Time (UTC)</HeadCell>
          <HeadCell>Decision</HeadCell>
          <HeadCell isFigure>Amount</HeadCell>
          <HeadCell isFigure>Score</HeadCell>
          <HeadCell>Category</HeadCell>
          <HeadCell>First reason</HeadCell>
          <HeadCell>Transaction</HeadCell>
          <HeadCell isFigure>Model</HeadCell>
        </tr>
      </thead>
      <tbody>
        {decisions.map((decision) => (
          <DecisionRow key={decision.trans_num} decision={decision} onOpen={onOpen} />
        ))}
      </tbody>
    </Table>
  );
}

interface DecisionRowProps {
  decision: DecisionEvent;
  onOpen: DecisionTableProps["onOpen"];
}

const DecisionRow = memo(function DecisionRow({ decision, onOpen }: DecisionRowProps) {
  return (
    <tr className="relative border-b border-rule hover:bg-paper-shade">
      <Cell kind="code">{formatTime(decision.ts)}</Cell>
      <Cell>
        <DecisionStamp decision={decision.decision} size="line" />
      </Cell>
      <Cell kind="figure">{formatAmount(decision.features.amt)}</Cell>
      <Cell kind="figure">{formatScore(decision.score)}</Cell>
      <Cell>{formatText(decision.features.category)}</Cell>
      <Cell kind="note">{decision.reasons[0]?.text}</Cell>
      <Cell kind="code">
        {onOpen ? (
          <button
            type="button"
            id={decision.trans_num}
            // Its invisible after element covers the row, so a click anywhere opens the case.
            className="cursor-pointer underline decoration-rule underline-offset-4 after:absolute after:inset-0"
            onClick={() => {
              onOpen(decision);
            }}
          >
            {decision.trans_num}
          </button>
        ) : (
          decision.trans_num
        )}
      </Cell>
      <Cell kind="figure">
        {decision.model_role} v{decision.model_version}
      </Cell>
    </tr>
  );
});
