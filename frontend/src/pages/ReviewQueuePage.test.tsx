import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, expect, it, vi } from "vitest";

import type { DecisionEvent } from "@/api/decisions";
import { createQueryClient } from "@/lib/queryClient";
import { ReviewQueuePage } from "@/pages/ReviewQueuePage";

import { openCases } from "../../e2e/consoleSamples";

const cases = openCases.slice(0, 3);
const [, judged] = cases;
if (!judged) {
  throw new Error("the tests need three open cases");
}

/** Answers like the API: a stored verdict removes the case from the next queue. */
class FakeApi {
  open: DecisionEvent[] = cases;
  labels: unknown[] = [];
  answerLabel: () => Promise<number> = () => Promise.resolve(200);

  fetch = async (path: string, init: RequestInit): Promise<Response> => {
    expect(init.credentials).toBe("include");
    if (path !== "/api/labels") {
      return Response.json({ items: this.open, next_before: null });
    }
    const verdict = JSON.parse(init.body as string) as { trans_num: string };
    this.labels.push(verdict);
    const status = await this.answerLabel();
    if (status === 200) {
      this.open = this.open.filter((entry) => entry.trans_num !== verdict.trans_num);
    }
    return Response.json(verdict, { status });
  };
}

let api: FakeApi;

beforeEach(() => {
  api = new FakeApi();
  vi.stubGlobal("fetch", api.fetch);
});

async function openCase({ trans_num }: DecisionEvent) {
  const user = userEvent.setup();
  render(
    <QueryClientProvider client={createQueryClient(vi.fn())}>
      <ReviewQueuePage />
    </QueryClientProvider>,
  );
  await user.click(await screen.findByRole("button", { name: trans_num }));
  return { user, panel: within(screen.getByRole("dialog")) };
}

function listedIds(): (string | null)[] {
  return screen.getAllByRole("button", { name: /^[0-9a-f]{32}$/ }).map((row) => row.textContent);
}

const ids = cases.map((entry) => entry.trans_num);
const otherIds = ids.filter((id) => id !== judged.trans_num);

it("removes the row before the verdict is stored, and keeps it out afterwards", async () => {
  let finish: (status: number) => void = () => undefined;
  api.answerLabel = () => new Promise((resolve) => (finish = resolve));
  const { user, panel } = await openCase(judged);

  await user.click(panel.getByRole("button", { name: "Fraud" }));
  await waitFor(() => {
    expect(api.labels).toEqual([{ trans_num: judged.trans_num, label: "fraud" }]);
  });
  expect(listedIds()).toEqual(otherIds);

  finish(200);
  expect(await screen.findByText(/Marked as fraud/)).toBeVisible();
  expect(listedIds()).toEqual(otherIds);
});

it("puts the row back in its place if the verdict is not stored", async () => {
  let finish: (status: number) => void = () => undefined;
  api.answerLabel = () => new Promise((resolve) => (finish = resolve));
  const { user, panel } = await openCase(judged);

  await user.click(panel.getByRole("button", { name: "Legit" }));
  await waitFor(() => {
    expect(listedIds()).toEqual(otherIds);
  });

  finish(500);
  expect(await screen.findByRole("alert")).toHaveTextContent(`${judged.trans_num} was not saved`);
  expect(listedIds()).toEqual(ids);
});

it("shows the reasons word for word and in order", async () => {
  const { panel } = await openCase(judged);
  const notes = panel.getAllByRole("listitem").map((note) => note.textContent);
  expect(notes).toEqual(judged.reasons.map((reason) => reason.text));
});

it("says so if a decision has no reasons", async () => {
  const oldCase = { ...judged, reasons: [] };
  api.open = [oldCase];
  const { panel } = await openCase(oldCase);
  expect(panel.getByText("No reasons are stored with this decision.")).toBeVisible();
});
