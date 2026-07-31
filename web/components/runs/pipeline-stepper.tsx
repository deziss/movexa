"use client";

import { CheckCircle2, CircleDashed, Loader2, XCircle } from "lucide-react";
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

  return (
    <div className="flex items-center">
      {STAGES.map((stage, i) => {
        const done = i < activeIndex || (i === activeIndex && status === "done");
        const isActive = i === activeIndex && !done;
        const isErrored = isActive && errored && terminal;

        return (
          <div key={stage} className="flex flex-1 items-center last:flex-initial">
            <div className="flex flex-col items-center gap-1">
              {isErrored ? (
                <XCircle className="size-5 text-destructive" />
              ) : done ? (
                <CheckCircle2 className="size-5 text-primary" />
              ) : isActive ? (
                <Loader2 className="size-5 animate-spin text-primary" />
              ) : (
                <CircleDashed className="size-5 text-muted-foreground" />
              )}
              <span
                className={cn(
                  "text-xs",
                  done || isActive ? "font-medium text-foreground" : "text-muted-foreground",
                  isErrored && "text-destructive",
                )}
              >
                {stage}
              </span>
            </div>
            {i < STAGES.length - 1 && (
              <div className={cn("mx-2 h-px flex-1", done ? "bg-primary" : "bg-border")} />
            )}
          </div>
        );
      })}
    </div>
  );
}
