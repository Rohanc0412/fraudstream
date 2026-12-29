/** Read which models are live, how the traffic is divided and which alerts fire. */
import { getJson } from "@/api/apiRequest";

export interface OpenAlert {
  name: string;
  severity: string | null;
  summary: string | null;
  active_since: string;
}

export interface ModelStatus {
  champion_version: string | null;
  challenger_version: string | null;
  canary_pct: number;
  shadow: boolean;
  /** Null if Prometheus does not answer, which is not the same as no alerts. */
  open_alerts: OpenAlert[] | null;
}

export function fetchModelStatus(signal: AbortSignal): Promise<ModelStatus> {
  return getJson("/api/model/status", signal);
}
