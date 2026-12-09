import { useEffect, useState } from "react";

/**
 * Light/dark theme (Tabler UI redesign): persisted in localStorage under
 * `nodaric-theme` (default light), applied via `data-bs-theme` on <html>.
 */
export type Theme = "light" | "dark";

const STORAGE_KEY = "nodaric-theme";

function readStored(): Theme {
  try {
    return localStorage.getItem(STORAGE_KEY) === "dark" ? "dark" : "light";
  } catch {
    return "light"; // storage unavailable (e.g. privacy mode) — default light.
  }
}

function apply(theme: Theme): void {
  document.documentElement.dataset.bsTheme = theme;
}

// Apply the stored theme at module load (idempotent; index.html's inline
// script is the pre-paint guarantee). The hook keeps <html> in sync after.
apply(readStored());

export function useTheme(): { theme: Theme; toggleTheme(): void } {
  const [theme, setTheme] = useState<Theme>(readStored);

  // Sync <html> with the state (covers storage changes between load and mount).
  useEffect(() => {
    apply(theme);
  }, [theme]);

  const toggleTheme = (): void => {
    const next: Theme = theme === "light" ? "dark" : "light";
    try {
      localStorage.setItem(STORAGE_KEY, next);
    } catch {
      // storage unavailable — the in-memory toggle still works.
    }
    apply(next);
    setTheme(next);
  };

  return { theme, toggleTheme };
}
