/** Read decisions: page by page from the review queue, or live from the stream. */
import { getJson } from "@/api/apiRequest";

export type Decision = "approve" | "review" | "decline";

interface Reason {
  feature: string;
  value: number | string;
  shap: number;
  text: string;
}

export interface DecisionEvent {
  trans_num: string;
  ts: string;
  features: Record<string, number | string>;
  score: number;
  decision: Decision;
  model_version: string;
  model_role: "champion" | "challenger";
  reasons: Reason[];
}

export interface QueuePage {
  items: DecisionEvent[];
  next_before: string | null;
}

/** Fetch open cases, newest first; `before` is `next_before` of the previous page. */
export function fetchQueuePage(before: string | null, signal: AbortSignal): Promise<QueuePage> {
  const query = new URLSearchParams({ status: "open", ...(before !== null && { before }) });
  return getJson(`/api/queue?${query.toString()}`, signal);
}

export type StreamState = "connecting" | "open" | "lost";

interface StreamHandlers {
  onDecision: (decision: DecisionEvent) => void;
  onStateChange: (state: StreamState) => void;
}

const RECONNECT_MS = 5_000;

/** Receive every new decision until the returned function is called. */
export function openDecisionStream({ onDecision, onStateChange }: StreamHandlers): () => void {
  let source: EventSource;
  let reconnectTimer: ReturnType<typeof setTimeout> | undefined;

  const connect = () => {
    source = new EventSource("/api/stream/decisions", { withCredentials: true });
    source.onopen = () => {
      onStateChange("open");
    };
    source.onmessage = (message: MessageEvent<string>) => {
      onDecision(JSON.parse(message.data) as DecisionEvent);
    };
    source.onerror = () => {
      onStateChange("lost");
      // The browser reconnects by itself, except after an error status such as a 502.
      if (source.readyState === EventSource.CLOSED) {
        reconnectTimer = setTimeout(connect, RECONNECT_MS);
      }
    };
  };

  connect();
  return () => {
    clearTimeout(reconnectTimer);
    source.close();
  };
}
