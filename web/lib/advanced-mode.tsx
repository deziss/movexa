"use client";

import { createContext, useContext, useEffect, useState } from "react";

const STORAGE_KEY = "movexa.advanced-mode";

type AdvancedModeContextValue = {
  advanced: boolean;
  setAdvanced: (value: boolean) => void;
};

const AdvancedModeContext = createContext<AdvancedModeContextValue | null>(null);

/**
 * Global simple/advanced dashboard mode, persisted to localStorage.
 *
 * Two things read this: dashboard density (raw run/job IDs, transport
 * decision/score, raw JSON — hidden when off, shown when on) and the New Job
 * form's field set (Basic shows name/source/dest/mode only; Advanced also
 * shows transport/performance/verify/filters/schedule). A per-form override
 * can still show more without flipping this global switch — see
 * new-job-sheet.tsx.
 */
export function AdvancedModeProvider({ children }: { children: React.ReactNode }) {
  // Lazy init reads localStorage directly (not in an effect) so the very
  // first client render already reflects the stored preference — avoids a
  // flash of the wrong mode. SSR/first-paint always sees `false` (no
  // localStorage on the server); the mismatch is corrected on mount below,
  // same tradeoff theme-toggle.tsx already accepts for next-themes.
  const [advanced, setAdvancedState] = useState(false);
  const [mounted, setMounted] = useState(false);

  useEffect(() => {
    setMounted(true);
    const stored = window.localStorage.getItem(STORAGE_KEY);
    if (stored === "true") setAdvancedState(true);
  }, []);

  const setAdvanced = (value: boolean) => {
    setAdvancedState(value);
    window.localStorage.setItem(STORAGE_KEY, String(value));
  };

  // Before mount, force `false` regardless of state to guarantee the SSR
  // and first-client-render markup match exactly (React hydration
  // requirement) — the real stored value takes effect one tick later.
  return (
    <AdvancedModeContext.Provider value={{ advanced: mounted ? advanced : false, setAdvanced }}>
      {children}
    </AdvancedModeContext.Provider>
  );
}

export function useAdvancedMode() {
  const ctx = useContext(AdvancedModeContext);
  if (!ctx) throw new Error("useAdvancedMode must be used within AdvancedModeProvider");
  return ctx;
}
