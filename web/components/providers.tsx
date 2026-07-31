"use client";

import { useState } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { ThemeProvider } from "next-themes";
import { Toaster } from "@/components/ui/sonner";
import { TooltipProvider } from "@/components/ui/tooltip";
import { AdvancedModeProvider } from "@/lib/advanced-mode";

export function Providers({ children }: { children: React.ReactNode }) {
  // One QueryClient per browser session (lazy `useState` init so it
  // survives re-renders but isn't shared across separate requests on the
  // server — standard TanStack Query + Next App Router setup).
  const [queryClient] = useState(
    () =>
      new QueryClient({
        defaultOptions: {
          queries: {
            staleTime: 5_000,
            refetchOnWindowFocus: false,
          },
        },
      }),
  );

  return (
    <ThemeProvider attribute="class" defaultTheme="system" enableSystem disableTransitionOnChange>
      <QueryClientProvider client={queryClient}>
        <AdvancedModeProvider>
          <TooltipProvider delay={200}>
            {children}
            <Toaster richColors closeButton />
          </TooltipProvider>
        </AdvancedModeProvider>
      </QueryClientProvider>
    </ThemeProvider>
  );
}
