"use client";

import { Button } from "@/components/ui/button";

export default function GlobalError({
  error,
  reset,
}: {
  error: Error & { digest?: string };
  reset: () => void;
}) {
  return (
    <html lang="en">
      <body>
        <div className="flex h-screen w-full flex-col items-center justify-center gap-4 text-center">
          <h2 className="text-2xl font-bold">Fatal Application Error</h2>
          <p className="text-muted-foreground max-w-md">
            The application encountered an unrecoverable error.
          </p>
          <Button onClick={() => reset()}>Restart Application</Button>
        </div>
      </body>
    </html>
  );
}
