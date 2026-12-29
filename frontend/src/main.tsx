import "@/theme.css";

import { QueryClientProvider } from "@tanstack/react-query";
import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
import { createBrowserRouter } from "react-router";
import { RouterProvider } from "react-router/dom";

import { applyTheme } from "@/hooks/useTheme";
import { createQueryClient } from "@/lib/queryClient";
import { LOGIN_PATH, routes } from "@/routes";

const root = document.getElementById("root");
if (root === null) {
  throw new Error("index.html has no element with the ID root");
}

const router = createBrowserRouter(routes);
const queryClient = createQueryClient(() => {
  if (router.state.location.pathname !== LOGIN_PATH) {
    void router.navigate(LOGIN_PATH, { replace: true });
  }
});

applyTheme();
createRoot(root).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  </StrictMode>,
);
