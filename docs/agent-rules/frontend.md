# Frontend rules (frontend/)

- Vite + React + TypeScript, Tailwind, shadcn/ui, TanStack Query, React Router.
- tsconfig `strict: true`; no `any`. ESLint with typescript-eslint strict, react-hooks and
  jsx-a11y; Prettier. `npm run lint`, `format:check`, `typecheck` and `build` must pass.
- Function components and hooks only. All API types and calls live in src/api/; server state only
  through TanStack Query, never fetch inside components.
- Naming: components PascalCase.tsx (ReviewQueue.tsx), hooks useCamelCase.ts
  (useDecisionStream.ts), other modules camelCase.ts.
- Accessible markup: labels on inputs, roles, keyboard navigation, visible focus.
- No copied components: extract shared pieces into src/components/. knip must report no unused
  files or exports; jscpd stays under 1%.
- Tests: Vitest for components, Playwright in e2e/ for user flows.
- `npm audit --audit-level=high` must pass; pin versions in package-lock.json.