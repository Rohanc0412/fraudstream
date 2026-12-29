import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { createMemoryRouter } from "react-router";
import { RouterProvider } from "react-router/dom";
import { beforeEach, expect, it, vi } from "vitest";

import { createQueryClient } from "@/lib/queryClient";
import { LOGIN_PATH, routes } from "@/routes";

import { modelStatus, openCases } from "../e2e/consoleSamples";

let isLoggedIn: boolean;

beforeEach(() => {
  isLoggedIn = false;
  vi.stubGlobal("matchMedia", () => ({ matches: false }));
  vi.stubGlobal("fetch", (path: string, init: RequestInit) => {
    if (path === "/api/login") {
      isLoggedIn = (init.body as string).includes('"right"');
      return Promise.resolve(new Response(null, { status: isLoggedIn ? 204 : 401 }));
    }
    const answer = path.startsWith("/api/queue")
      ? { items: openCases, next_before: null }
      : modelStatus;
    return Promise.resolve(Response.json(answer, { status: isLoggedIn ? 200 : 401 }));
  });
});

function openPage(path: string) {
  const router = createMemoryRouter(routes, { initialEntries: [path] });
  const queryClient = createQueryClient(() => void router.navigate(LOGIN_PATH));
  render(
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>,
  );
  return router;
}

it("asks for a login without a session and rejects a wrong password", async () => {
  const user = userEvent.setup();
  openPage("/queue");

  await user.type(await screen.findByLabelText("Name"), "analyst");
  await user.type(screen.getByLabelText("Password"), "wrong");
  await user.click(screen.getByRole("button", { name: "Log in" }));

  expect(await screen.findByRole("alert")).toHaveTextContent("Wrong name or password.");
});

it("shows the live models and the alerts", async () => {
  isLoggedIn = true;
  openPage("/queue");

  expect(await screen.findByText("v12")).toBeVisible();
  expect(screen.getByText("v13")).toBeVisible();
  expect(screen.getByText("10%")).toBeVisible();
  expect(screen.getByText("LiveCaptureRateLow")).toBeInTheDocument();
});
