// @vitest-environment node
/** Shows that ESLint finds every way around the theme, and that no second stylesheet exists. */
import { readdirSync } from "node:fs";

import { ESLint } from "eslint";
import { describe, expect, it } from "vitest";

const LINT_TIMEOUT_MS = 60_000;

/** Lint a component as if it were in src/; returns the rules that it breaks. */
async function findBrokenRules(jsx: string): Promise<string[]> {
  const code = `export function Sample() {\n  return ${jsx};\n}\n`;
  const [result] = await new ESLint().lintText(code, { filePath: "src/routes.tsx" });
  return (result?.messages ?? []).map((message) => message.ruleId ?? message.message);
}

describe("theme", () => {
  it("is the only stylesheet", () => {
    const files = readdirSync("src", { recursive: true, encoding: "utf-8" });
    expect(files.filter((file) => /\.(css|scss|sass|less)$/.test(file))).toEqual(["theme.css"]);
  });

  it(
    "accepts classes made of its tokens",
    async () => {
      expect(await findBrokenRules('<p className="px-cell text-note text-ink">a</p>')).toEqual([]);
    },
    LINT_TIMEOUT_MS,
  );

  it.each([
    ["a Tailwind colour", '<p className="text-red-500">a</p>', "no-unknown-classes"],
    ["Tailwind spacing", '<p className="p-4">a</p>', "no-unknown-classes"],
    ["a Tailwind font size", '<p className="text-sm">a</p>', "no-unknown-classes"],
    ["an arbitrary length", '<p className="mt-[13px]">a</p>', "no-restricted-classes"],
    ["an arbitrary font", '<p className="font-[Arial]">a</p>', "no-restricted-classes"],
    ["an inline style", "<p style={{ margin: 4 }}>a</p>", "no-restricted-syntax"],
    ["a colour in code", '<p title="#b02a12">a</p>', "no-restricted-syntax"],
    ["a length in a template", "<p title={`${String(1)} 12px`}>a</p>", "no-restricted-syntax"],
  ])(
    "rejects %s",
    async (_name, jsx, rule) => {
      const broken = await findBrokenRules(jsx);
      expect(broken.some((id) => id.endsWith(rule))).toBe(true);
    },
    LINT_TIMEOUT_MS,
  );
});
