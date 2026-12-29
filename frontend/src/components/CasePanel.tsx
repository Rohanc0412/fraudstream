import type { ReactNode } from "react";

import type { DecisionEvent } from "@/api/decisions";
import type { Label } from "@/api/labels";
import { DecisionStamp } from "@/components/DecisionStamp";
import { Button } from "@/components/ui/Button";
import { SidePanel } from "@/components/ui/SidePanel";
import { Cell, HeadCell, Table } from "@/components/ui/Table";
import {
  formatAmount,
  formatCount,
  formatDistance,
  formatScore,
  formatSinceLast,
  formatText,
  formatTime,
} from "@/lib/format";

const WINDOWS = [
  { name: "1 hour", suffix: "1h" },
  { name: "24 hours", suffix: "24h" },
  { name: "7 days", suffix: "7d" },
];

interface CasePanelProps {
  decision: DecisionEvent;
  onJudge: (label: Label) => void;
  onClose: () => void;
  onClosed: () => void;
}

/** One case of the review queue: the transaction, why it was flagged, and the verdict. */
export function CasePanel({ decision, onJudge, onClose, onClosed }: CasePanelProps) {
  const { features } = decision;
  return (
    <SidePanel
      title="Case"
      description={decision.trans_num}
      mark={<DecisionStamp decision={decision.decision} size="page" />}
      onClose={onClose}
      onClosed={onClosed}
      footer={
        <div className="flex gap-cell">
          <VerdictButton
            onClick={() => {
              onJudge("fraud");
            }}
          >
            Fraud
          </VerdictButton>
          <VerdictButton
            onClick={() => {
              onJudge("legit");
            }}
          >
            Legit
          </VerdictButton>
        </div>
      }
    >
      <Section title="Transaction">
        <dl>
          <Fact name="Amount">{formatAmount(features.amt)}</Fact>
          <Fact name="Score">{formatScore(decision.score)}</Fact>
          <Fact name="Time (UTC)">{formatTime(decision.ts)}</Fact>
          <Fact name="Category">{formatText(features.category)}</Fact>
          <Fact name="Merchant from home">{formatDistance(features.dist_km)}</Fact>
          <Fact name="Model">
            {decision.model_role} v{decision.model_version}
          </Fact>
        </dl>
      </Section>
      <Section title="Case notes">
        {decision.reasons.length === 0 ? (
          <p>No reasons are stored with this decision.</p>
        ) : (
          <ol className="list-decimal pl-section font-mono">
            {decision.reasons.map((reason) => (
              <li key={reason.feature} className="border-b border-rule py-snug">
                {reason.text}
              </li>
            ))}
          </ol>
        )}
      </Section>
      <Section title="Card history before this transaction">
        <Table label="Card history">
          <thead>
            <tr>
              <HeadCell>Last</HeadCell>
              <HeadCell isFigure>Count</HeadCell>
              <HeadCell isFigure>Total</HeadCell>
              <HeadCell isFigure>Largest</HeadCell>
            </tr>
          </thead>
          <tbody>
            {WINDOWS.map(({ name, suffix }) => (
              <tr key={suffix} className="border-b border-rule">
                <Cell>{name}</Cell>
                <Cell kind="figure">{formatCount(features[`cnt_${suffix}`])}</Cell>
                <Cell kind="figure">{formatAmount(features[`sum_amt_${suffix}`])}</Cell>
                <Cell kind="figure">{formatAmount(features[`max_amt_${suffix}`])}</Cell>
              </tr>
            ))}
          </tbody>
        </Table>
        <dl>
          <Fact name="Since the previous transaction">
            {formatSinceLast(features.secs_since_last)}
          </Fact>
        </dl>
      </Section>
    </SidePanel>
  );
}

function VerdictButton(props: { onClick: () => void; children: string }) {
  return <Button variant="outline" size="large" {...props} />;
}

function Section({ title, children }: { title: string; children: ReactNode }) {
  return (
    <section className="mb-section">
      <h3 className="mb-snug font-serif text-lead font-medium">{title}</h3>
      {children}
    </section>
  );
}

function Fact({ name, children }: { name: string; children: ReactNode }) {
  return (
    <div className="flex items-baseline justify-between gap-group border-b border-rule py-tight">
      <dt className="text-ink-faded">{name}</dt>
      <dd className="text-right font-mono tabular-nums">{children}</dd>
    </div>
  );
}
