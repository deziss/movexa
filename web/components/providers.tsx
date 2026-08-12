"use client";

import { useState } from "react";
import { QueryClient, QueryClientProvider, QueryCache, MutationCache } from "@tanstack/react-query";
import { ThemeProvider } from "next-themes";
import { Toaster } from "@/components/ui/sonner";
import { toast } from "sonner";
import { TooltipProvider } from "@/components/ui/tooltip";
import { AdvancedModeProvider } from "@/lib/advanced-mode";

export function Providers({ children }: { children: React.ReactNode }) {
  // One QueryClient per browser session (lazy `useState` init so it
  // survives re-renders but isn't shared across separate requests on the
  // server — standard TanStack Query + Next App Router setup).
  const [queryClient] = useState(
    () =>
      new QueryClient({
        queryCache: new QueryCache({
          onError: (error) => {
            toast.error(error.message || "Failed to load data");
          },
        }),
        mutationCache: new MutationCache({
          onError: (error) => {
            toast.error(error.message || "Operation failed");
          },
        }),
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
