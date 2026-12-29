/** Which page each address shows. */
import { Navigate, type RouteObject } from "react-router";

import { ConsoleLayout } from "@/components/ConsoleLayout";
import { LiveFeedPage } from "@/pages/LiveFeedPage";
import { LoginPage } from "@/pages/LoginPage";
import { ReviewQueuePage } from "@/pages/ReviewQueuePage";

export const LOGIN_PATH = "/login";

export const routes: RouteObject[] = [
  { path: LOGIN_PATH, element: <LoginPage /> },
  {
    element: <ConsoleLayout />,
    children: [
      { path: "/", element: <LiveFeedPage /> },
      { path: "/queue", element: <ReviewQueuePage /> },
      { path: "*", element: <Navigate to="/" replace /> },
    ],
  },
];
