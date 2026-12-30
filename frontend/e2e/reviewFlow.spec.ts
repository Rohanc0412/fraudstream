/** Follows one flagged transaction through the real API, from the live feed to the labels table. */
import path from "node:path";

import { expect, type Page, test } from "@playwright/test";

import type { QueuePage } from "@/api/decisions";

import { startReviewBackend } from "./reviewBackend";

// Training the small model, starting the scorer and, at the end, deleting everything.
const BACKEND_TIMEOUT = 300_000;
const REPLAY_TIMEOUT = 90_000;

let backend: ReturnType<typeof startReviewBackend>;

test.beforeAll(async () => {
  test.setTimeout(BACKEND_TIMEOUT);
  backend = startReviewBackend(path.join(test.info().project.outputDir, "review-backend.log"));
  await backend.login;
});

test.afterAll(async () => {
  test.setTimeout(BACKEND_TIMEOUT);
  await backend.stop();
});

/** Ask the API itself, with the session of the page, for the IDs of all open cases. */
async function readOpenCases(page: Page): Promise<string[]> {
  const queue = await page.evaluate(async () => {
    const response = await fetch("/api/queue?status=open&limit=200");
    return (await response.json()) as QueuePage;
  });
  expect(queue.next_before, "all open cases are on one page").toBeNull();
  return queue.items.map((item) => item.trans_num);
}

test("a flagged transaction from the replay is marked as fraud", async ({ page }) => {
  test.setTimeout(REPLAY_TIMEOUT);
  const { username, password } = await backend.login;
  await page.goto("/login");
  await page.getByLabel("Name").fill(username);
  await page.getByLabel("Password").fill(password);
  await page.getByRole("button", { name: "Log in" }).click();
  await expect(page.getByText("Every decision as it is made")).toBeVisible();

  const replay = backend.replay();
  const lines = page.getByRole("region", { name: "Live decisions" }).getByRole("row");
  // The head of the table is a line too.
  await expect(lines.nth(1)).toBeVisible({ timeout: 20_000 });
  const count = await lines.count();
  await expect.poll(() => lines.count()).toBeGreaterThan(count);
  await replay;

  await page.getByRole("link", { name: "Review queue" }).click();
  const before = await readOpenCases(page);
  expect(before, "the replay has flagged transactions").not.toHaveLength(0);
  const [transNum = ""] = before;
  const openCase = page.getByRole("button", { name: transNum, exact: true });
  await openCase.click();
  const panel = page.getByRole("dialog");
  await expect(panel).toContainText(transNum);
  await panel.getByRole("button", { name: "Fraud" }).click();

  await expect(page.getByText(`Marked as fraud: ${transNum}`)).toBeVisible();
  await expect(openCase).toBeHidden();
  expect(await readOpenCases(page)).toEqual(before.filter((id) => id !== transNum));
  expect(await backend.readLabels()).toEqual([
    { trans_num: transNum, is_fraud: true, source: "analyst" },
  ]);
});
