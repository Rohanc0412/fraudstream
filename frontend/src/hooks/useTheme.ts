import { useState } from "react";

type Theme = "paper" | "carbon";

const STORAGE_KEY = "fraudstream-theme";

function readTheme(): Theme {
  const stored = localStorage.getItem(STORAGE_KEY);
  if (stored === "paper" || stored === "carbon") {
    return stored;
  }
  return window.matchMedia("(prefers-color-scheme: dark)").matches ? "carbon" : "paper";
}

/** Apply the chosen theme, or that of the operating system, before anything is drawn. */
export function applyTheme(theme: Theme = readTheme()): void {
  document.documentElement.dataset.theme = theme;
}

export function useTheme() {
  const [theme, setTheme] = useState(readTheme);
  const other: Theme = theme === "paper" ? "carbon" : "paper";
  const toggleTheme = () => {
    localStorage.setItem(STORAGE_KEY, other);
    applyTheme(other);
    setTheme(other);
  };
  return { theme, toggleTheme };
}
