import { NavLink, Outlet } from "react-router";

import { ModelStatusBar } from "@/components/ModelStatusBar";
import { ThemeToggle } from "@/components/ThemeToggle";

const PAGES = [
  { path: "/", name: "Live feed" },
  { path: "/queue", name: "Review queue" },
];

/** The frame of every page behind the login. */
export function ConsoleLayout() {
  return (
    <>
      <header className="rule-double-b">
        <div className="mx-auto flex max-w-sheet flex-wrap items-baseline gap-x-section gap-y-snug px-group py-cell lg:px-margin">
          <p className="font-serif text-heading font-bold">FraudStream</p>
          <nav aria-label="Pages" className="flex grow gap-group">
            {PAGES.map(({ path, name }) => (
              <NavLink
                key={path}
                to={path}
                className="border-b-2 border-paper hover:border-rule current-page:border-ink current-page:font-semibold"
              >
                {name}
              </NavLink>
            ))}
          </nav>
          <ThemeToggle />
        </div>
      </header>
      <ModelStatusBar />
      <main className="mx-auto max-w-sheet px-group py-section lg:px-margin">
        <Outlet />
      </main>
    </>
  );
}
