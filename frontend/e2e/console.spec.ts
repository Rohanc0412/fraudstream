/** Opens every page in both themes, checks it with axe and saves its picture for the docs. */
import path from "node:path";

import { AxeBuilder } from "@axe-core/playwright";
import { expect, type Page, test } from "@playwright/test";

import { feedDecisions, modelStatus, openCases } from "./consoleSamples";

const PICTURES = path.join(import.meta.dirname, "../../docs/images/console");
const [firstCase] = openCases;
if (!firstCase) {
  throw new Error("the tests need an open case");
}

/** Answer /api in place of the real API. */
async function answerApi(page: Page) {
  await page.route("**/api/model/status", (route) => route.fulfill({ json: modelStatus }));
  await page.route("**/api/queue?*", (route) =>
    route.fulfill({ json: { items: openCases, next_before: null } }),
  );
  // A routed answer ends at once, and the page would report a lost connection.
  await page.addInitScript((decisions) => {
    window.EventSource = class extends EventTarget {
      onopen?: () => void;
      onmessage?: (message: { data: string }) => void;
      close = () => undefined;

      constructor() {
        super();
        setTimeout(() => {
          this.onopen?.();
          for (const decision of decisions) {
            this.onmessage?.({ data: JSON.stringify(decision) });
          }
        });
      }
    } as unknown as typeof EventSource;
  }, feedDecisions.toReversed());
}

const pages = [
  {
    name: "login",
    open: async (page: Page) => {
      await page.goto("/login");
      await expect(page.getByLabel("Password")).toBeVisible();
    },
  },
  {
    name: "live-feed",
    open: async (page: Page) => {
      await page.goto("/");
      await expect(page.getByRole("row")).toHaveCount(feedDecisions.length + 1);
    },
  },
  {
    name: "review-queue",
    open: async (page: Page) => {
      await page.goto("/queue");
      await expect(page.getByRole("row")).toHaveCount(openCases.length + 1);
    },
  },
  {
    name: "case",
    open: async (page: Page) => {
      await page.goto("/queue");
      // Its middle, which is not the ID.
      await page.getByRole("row").nth(1).click();
      await expect(page.getByRole("dialog")).toContainText(firstCase.trans_num);
    },
  },
];

for (const theme of ["paper", "carbon"]) {
  for (const { name, open } of pages) {
    test(`${name} in ${theme} is accessible`, async ({ page }) => {
      await answerApi(page);
      await page.addInitScript((value) => {
        localStorage.setItem("fraudstream-theme", value);
      }, theme);
      await open(page);
      await page.evaluate(() => document.fonts.ready);

      const { violations } = await new AxeBuilder({ page }).analyze();
      const severe = violations.filter(
        ({ impact }) => impact === "serious" || impact === "critical",
      );
      expect(severe).toEqual([]);

      await page.screenshot({ path: path.join(PICTURES, `${name}-${theme}.png`) });
    });
  }
}

test("a case can be opened and closed with the keyboard", async ({ page }) => {
  await answerApi(page);
  await page.goto("/queue");
  const row = page.getByRole("button", { name: firstCase.trans_num });

  await row.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("dialog")).toBeVisible();
  await page.keyboard.press("Escape");

  await expect(page.getByRole("dialog")).toBeHidden();
  await expect(row).toBeFocused();
});
