import { describe, expect, it } from "vitest";

import { addToFeed, type QueueData, removeFromQueue, restoreToQueue } from "@/lib/decisionLists";

import { feedDecisions, openCases } from "../../e2e/consoleSamples";

const [first, second, third, fourth] = openCases;
if (!first || !second || !third || !fourth) {
  throw new Error("the tests need four open cases");
}
const queue: QueueData = {
  pages: [
    { items: [first, second], next_before: second.trans_num },
    { items: [third, fourth], next_before: null },
  ],
  pageParams: [null, second.trans_num],
};

describe("addToFeed", () => {
  it("shows the latest arrival first", () => {
    expect(addToFeed([first], [second, third])).toEqual([third, second, first]);
  });

  it("shows a repeated decision once", () => {
    expect(addToFeed([first, second], [second])).toEqual([second, first]);
  });

  it("keeps 200 rows", () => {
    const arrived = Array.from({ length: 250 }, (_, index) => ({
      ...first,
      trans_num: String(index),
    }));
    const rows = addToFeed(feedDecisions, arrived);
    expect(rows).toHaveLength(200);
    expect(rows[0]?.trans_num).toBe("249");
  });
});

describe("restoreToQueue", () => {
  it.each([first, second, third, fourth])("puts case %# back in its place", (decision) => {
    const restored = restoreToQueue(removeFromQueue(queue, decision.trans_num), decision);
    expect(restored.pages.flatMap((page) => page.items)).toEqual([first, second, third, fourth]);
  });

  it("does not bring back another judged case", () => {
    const judged = removeFromQueue(removeFromQueue(queue, first.trans_num), third.trans_num);
    const restored = restoreToQueue(judged, third);
    expect(restored.pages.flatMap((page) => page.items)).toEqual([second, third, fourth]);
  });

  it("does not repeat a case that a refresh has brought back", () => {
    expect(restoreToQueue(queue, first)).toBe(queue);
  });
});
