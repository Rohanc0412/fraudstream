import js from "@eslint/js";
import tailwind from "eslint-plugin-better-tailwindcss";
import jsxA11y from "eslint-plugin-jsx-a11y";
import reactHooks from "eslint-plugin-react-hooks";
import { defineConfig, globalIgnores } from "eslint/config";
import globals from "globals";
import tseslint from "typescript-eslint";

// Colours and lengths that would bypass src/theme.css.
const COLOR = String.raw`#[0-9a-f]{3,8}\b|\b(rgb|hsl|hwb|lab|lch|oklab|oklch|color|color-mix)a?\(`;
const LENGTH = String.raw`\b\d+(\.\d+)?(px|rem|em|ch|pt|vh|vw)\b`;
const HARD_CODED = `/${COLOR}|${LENGTH}/i`;
const USE_THEME = "Use a token from src/theme.css instead of a hard-coded value.";

export default defineConfig(
  globalIgnores(["dist", "test-results"]),
  js.configs.recommended,
  {
    files: ["**/*.{ts,tsx}"],
    extends: [tseslint.configs.strictTypeChecked, reactHooks.configs.flat.recommended],
    languageOptions: { parserOptions: { projectService: true } },
    rules: {
      "@typescript-eslint/restrict-template-expressions": ["error", { allowNumber: true }],
    },
  },
  {
    files: ["src/**/*.{ts,tsx}"],
    extends: [jsxA11y.flatConfigs.strict],
    plugins: { "better-tailwindcss": tailwind },
    languageOptions: { globals: globals.browser },
    settings: { "better-tailwindcss": { entryPoint: "src/theme.css" } },
    rules: {
      // theme.css removes Tailwind's own scales, so p-4 or text-red-500 is an unknown class.
      "better-tailwindcss/no-unknown-classes": "error",
      "better-tailwindcss/no-conflicting-classes": "error",
      "better-tailwindcss/no-restricted-classes": [
        "error",
        { restrict: [{ pattern: String.raw`.*[\[(].*[\])].*`, message: USE_THEME }] },
      ],
      "no-restricted-syntax": [
        "error",
        { selector: "JSXAttribute[name.name=/^(style|fill|stroke|color)$/]", message: USE_THEME },
        { selector: `Literal[value=${HARD_CODED}]`, message: USE_THEME },
        { selector: `TemplateElement[value.raw=${HARD_CODED}]`, message: USE_THEME },
      ],
    },
  },
  {
    // It names bad values to show that the rules above find them.
    files: ["src/theme.test.ts"],
    rules: { "no-restricted-syntax": "off" },
  },
);
