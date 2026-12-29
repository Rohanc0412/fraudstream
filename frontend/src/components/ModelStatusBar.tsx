import type { ReactNode } from "react";

import type { ModelStatus, OpenAlert } from "@/api/modelStatus";
import { useModelStatus } from "@/hooks/useModelStatus";
import { formatTime } from "@/lib/format";

/** The live models, the canary and the alerts, read again every few seconds. */
export function ModelStatusBar() {
  const { data, isError } = useModelStatus();
  return (
    <section aria-label="Model status" className="border-b border-ink bg-paper-shade">
      <div className="mx-auto flex max-w-sheet flex-wrap items-baseline gap-x-section gap-y-tight px-group py-snug lg:px-margin">
        {data ? <StatusEntries status={data} /> : null}
        {isError ? (
          <p className="font-semibold">
            {data
              ? "The API stopped answering; these are the last known values."
              : "The model status cannot be read."}
          </p>
        ) : null}
        {!data && !isError ? <p>Reading the model status</p> : null}
      </div>
    </section>
  );
}

function StatusEntries({ status }: { status: ModelStatus }) {
  return (
    <>
      <dl className="flex flex-wrap gap-x-section gap-y-tight">
        <Entry name="Champion">{formatVersion(status.champion_version)}</Entry>
        <Entry name="Challenger">{formatVersion(status.challenger_version)}</Entry>
        <Entry name="Canary">{status.canary_pct}%</Entry>
        <Entry name="Shadow">{status.shadow ? "on" : "off"}</Entry>
        {status.open_alerts?.length ? null : (
          <Entry name="Alerts">{status.open_alerts ? "0" : "unknown"}</Entry>
        )}
      </dl>
      {status.open_alerts?.length ? <AlertList alerts={status.open_alerts} /> : null}
    </>
  );
}

function AlertList({ alerts }: { alerts: OpenAlert[] }) {
  return (
    <details className="open:w-full">
      <summary className="w-fit cursor-pointer bg-ink px-snug font-semibold text-paper">
        Alerts <span className="font-mono">{alerts.length}</span>
      </summary>
      <ul className="mt-snug border-t border-ink">
        {alerts.map((alert) => (
          <li
            key={`${alert.name} ${alert.active_since}`}
            className="flex flex-wrap gap-x-group border-b border-rule py-tight"
          >
            <span className="font-semibold">{alert.name}</span>
            <span>{alert.severity}</span>
            <span className="grow">{alert.summary}</span>
            <span className="font-mono tabular-nums">
              since {formatTime(alert.active_since)} UTC
            </span>
          </li>
        ))}
      </ul>
    </details>
  );
}

function formatVersion(version: string | null): string {
  return version === null ? "none" : `v${version}`;
}

function Entry({ name, children }: { name: string; children: ReactNode }) {
  return (
    <div className="flex items-baseline gap-snug">
      <dt className="text-ink-faded">{name}</dt>
      <dd className="font-mono font-semibold tabular-nums">{children}</dd>
    </div>
  );
}
