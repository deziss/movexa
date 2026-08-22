"use client";

import { Badge } from "@/components/ui/badge";

/**
 * The single source of truth for how a run's status is colored.
 *
 * Lifted out of dashboard-view.tsx because the dashboard's "Recent Migration
 * Runs" table and the full /runs table render the *same* statuses from the
 * *same* endpoint — while each owned its own mapping they had already
 * drifted: `done` was an emerald "Completed" pill on the dashboard and a
 * solid indigo `done` pill on /runs, which also mis-signalled indigo (the
 * color of "you can click this") as a terminal state. One function, imported
 * by both, is what keeps that from happening again.
 *
 * The color vocabulary:
 *   emerald     — finished, and finished well
 *   signal      — happening right now (cyan is reserved for live motion)
 *   secondary   — accepted/queued, but nothing is moving yet
 *   destructive — failed
 *   outline     — stopped deliberately, or a status we don't recognize
 */
export function runStatusBadge(status: string) {
  switch (status.toLowerCase()) {
    case "completed":
    case "done":
      return <Badge className="border-emerald-500/30 bg-emerald-500/15 text-emerald-600 hover:bg-emerald-500/25">Completed</Badge>;
    case "running":
      // Signal, not primary — this badge means "happening now," which is a
      // different fact than "you can click this."
      return <Badge className="animate-pulse border-signal/30 bg-signal/15 text-signal hover:bg-signal/25">Running</Badge>;
    case "planning":
      return <Badge className="animate-pulse border-signal/30 bg-signal/15 text-signal hover:bg-signal/25">Planning</Badge>;
    case "verifying":
      return <Badge className="animate-pulse border-signal/30 bg-signal/15 text-signal hover:bg-signal/25">Verifying</Badge>;
    case "planned":
      return <Badge variant="secondary">Planned</Badge>;
    case "failed":
      return <Badge variant="destructive">Failed</Badge>;
    case "cancelled":
    case "canceled":
      return <Badge variant="outline" className="text-muted-foreground">Cancelled</Badge>;
    default:
      return <Badge variant="outline">{status}</Badge>;
  }
}

/**
 * Per-item status inside one run (`transfer_items.status`) — a different
 * vocabulary from the run's own status (`pending -> active -> verifying ->
 * done|failed|skipped`, see lib/api.ts `ItemStatus`), so it gets its own
 * mapping rather than being squeezed through `runStatusBadge`. Same color
 * semantics, so a glance down the Items table reads the same way as a glance
 * down the Runs table.
 */
export function itemStatusBadge(status: string) {
  switch (status.toLowerCase()) {
    case "done":
      return <Badge className="border-emerald-500/30 bg-emerald-500/15 text-emerald-600 hover:bg-emerald-500/25">Done</Badge>;
    case "active":
      return <Badge className="animate-pulse border-signal/30 bg-signal/15 text-signal hover:bg-signal/25">Active</Badge>;
    case "verifying":
      return <Badge className="animate-pulse border-signal/30 bg-signal/15 text-signal hover:bg-signal/25">Verifying</Badge>;
    case "pending":
      return <Badge variant="secondary">Pending</Badge>;
    case "failed":
      return <Badge variant="destructive">Failed</Badge>;
    case "skipped":
      return <Badge variant="outline" className="text-muted-foreground">Skipped</Badge>;
    default:
      return <Badge variant="outline">{status}</Badge>;
  }
}
