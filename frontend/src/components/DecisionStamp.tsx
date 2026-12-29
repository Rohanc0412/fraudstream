import { cva } from "class-variance-authority";

import type { Decision } from "@/api/decisions";

const stampStyle = cva("inline-block px-snug font-bold tracking-stamp uppercase", {
  variants: {
    size: { line: "text-stamp", page: "text-heading" },
    decision: {
      decline: "border-2 stamp-tilt-left border-stamp-decline text-stamp-decline",
      review: "border-2 stamp-tilt-right border-stamp-review text-stamp-review",
      // On nearly every line of the feed, so it is lighter than the other two.
      approve: "border stamp-tilt-left border-stamp-approve text-stamp-approve",
    },
  },
});

interface DecisionStampProps {
  decision: Decision;
  /** For a line of a table or for a whole page. */
  size: "line" | "page";
}

export function DecisionStamp({ decision, size }: DecisionStampProps) {
  return <span className={stampStyle({ decision, size })}>{decision}</span>;
}
