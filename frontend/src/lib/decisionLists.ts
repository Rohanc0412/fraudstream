/** Change lists of decisions without touching the originals, for the query cache. */
import type { InfiniteData } from "@tanstack/react-query";

import type { DecisionEvent, QueuePage } from "@/api/decisions";

export type QueueData = InfiniteData<QueuePage, string | null>;

const MAX_FEED_ROWS = 200;

/** Put the arrived decisions, oldest first, on top of the feed and drop repeated and old rows. */
export function addToFeed(shown: DecisionEvent[], arrived: DecisionEvent[]): DecisionEvent[] {
  const rows = new Map<string, DecisionEvent>();
  for (const decision of [...arrived.toReversed(), ...shown]) {
    // A redelivered transaction is decided again with the same ID.
    if (!rows.has(decision.trans_num)) {
      rows.set(decision.trans_num, decision);
    }
  }
  return [...rows.values()].slice(0, MAX_FEED_ROWS);
}

/** Order as the API does: by event time, then by ID, both descending. */
function compareNewestFirst(a: DecisionEvent, b: DecisionEvent): number {
  return Date.parse(b.ts) - Date.parse(a.ts) || (a.trans_num < b.trans_num ? 1 : -1);
}

export function removeFromQueue(data: QueueData, transNum: string): QueueData {
  const pages = data.pages.map((page) => ({
    ...page,
    items: page.items.filter((item) => item.trans_num !== transNum),
  }));
  return { ...data, pages };
}

/**
 * Put one case back in its place. Restoring a copy of the whole queue instead would also bring back
 * cases that were judged successfully in the meantime.
 */
export function restoreToQueue(data: QueueData, decision: DecisionEvent): QueueData {
  if (data.pages.some((page) => page.items.some((i) => i.trans_num === decision.trans_num))) {
    return data;
  }
  const olderAt = data.pages.findIndex((page) =>
    page.items.some((item) => compareNewestFirst(decision, item) < 0),
  );
  const target = olderAt === -1 ? data.pages.length - 1 : olderAt;
  const pages = data.pages.map((page, index) =>
    index === target
      ? { ...page, items: [...page.items, decision].sort(compareNewestFirst) }
      : page,
  );
  return { ...data, pages };
}
