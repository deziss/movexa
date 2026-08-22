"use client";

import { CheckCircle2, CircleDashed, Loader2, XCircle } from "lucide-react";
import { Skeleton } from "@/components/ui/skeleton";
import { cn } from "@/lib/utils";
import type { RunStatus } from "@/lib/api";

const STAGES = ["Discover", "Plan", "Transfer", "Verify", "Done"] as const;

/** Maps a run's status to how far along the fixed Discover→Plan→Transfer→
 * Verify→Done pipeline it is. The backend only exposes planning/planned/
 * running/verifying/done/failed/cancelled — Discover has no status of its
 * own (it's the first half of "planning"), so it's inferred rather than
 * directly reported. */
function stageIndexFor(status: RunStatus | undefined): { index: number; errored: boolean } {
  switch (status) {
    case "planning":
      return { index: 0, errored: false };
    case "planned":
      return { index: 1, errored: false };
    case "running":
      return { index: 2, errored: false };
    case "verifying":
      return { index: 3, errored: false };
    case "done":
      return { index: 4, errored: false };
    case "failed":
      // Best-effort: a failed run is shown as having gotten as far as
      // Transfer (the most common failure point) rather than claiming a
      // stage it may never have reached — the run's own error message
      // (shown alongside this) carries the real detail.
      return { index: 2, errored: true };
    case "cancelled":
      return { index: 2, errored: true };
    default:
      return { index: 0, errored: false };
  }
}

export function PipelineStepper({ status }: { status: RunStatus | undefined }) {
  const { index: activeIndex, errored } = stageIndexFor(status);
  const terminal = status === "done" || status === "failed" || status === "cancelled";

  // An unknown status is not the same fact as "Discover is in progress" —
  // spinning the first stage while the run query is still in flight claimed
  // a stage the run may not be in. Skeleton until we actually know.
  if (status === undefined) {
    return (
      <div className="flex items-center gap-2" aria-busy>
        {STAGES.map((stage) => (
          <div key={stage} className="flex flex-1 flex-col items-center gap-1.5 last:flex-initial">
            <Skeleton className="size-5 rounded-full" />
            <Skeleton className="h-3 w-12" />
          </div>
        ))}
      </div>
    );
  }

  return (
    <ol className="flex items-center" aria-label="Run pipeline progress">
      {STAGES.map((stage, i) => {
        const done = i < activeIndex || (i === activeIndex && status === "done");
        const isActive = i === activeIndex && !done;
        const isErrored = isActive && errored && terminal;
        // In-flight, not merely selected: signal (cyan), never primary.
        const isLive = isActive && !isErrored;

        return (
          <li key={stage} className="flex flex-1 items-center last:flex-initial">
            <div className="flex flex-col items-center gap-1" aria-current={isActive ? "step" : undefined}>
              {isErrored ? (
                <XCircle className="size-5 text-destructive" />
              ) : done ? (
                <CheckCircle2 className="size-5 text-primary" />
              ) : isLive ? (
                <Loader2 className="size-5 animate-spin text-signal" />
              ) : (
                <CircleDashed className="size-5 text-muted-foreground" />
              )}
              <span
                className={cn(
                  "font-heading text-xs",
                  done ? "font-medium text-foreground" : "text-muted-foreground",
                  isLive && "font-medium text-signal",
                  isErrored && "font-medium text-destructive",
                )}
              >
                {stage}
              </span>
              <span className="sr-only">
                {isErrored ? "stopped" : done ? "complete" : isLive ? "in progress" : "not started"}
              </span>
            </div>
            {i < STAGES.length - 1 && (
              <div className={cn("mx-2 h-px flex-1", done ? "bg-primary" : "bg-border")} />
            )}
          </li>
        );
      })}
    </ol>
  );
}
