"use client";

import { useEffect, useMemo, useState } from "react";
import Link from "next/link";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { createColumnHelper, flexRender, getCoreRowModel, useReactTable } from "@tanstack/react-table";
import { motion, useReducedMotion } from "motion/react";
import { toast } from "sonner";
import { ArrowLeft, FileCheck2, Files, PlayCircle } from "lucide-react";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Badge } from "@/components/ui/badge";
import { Progress } from "@/components/ui/progress";
import { Skeleton } from "@/components/ui/skeleton";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { EmptyState, InlineError } from "@/components/empty-state";
import { PipelineStepper } from "@/components/runs/pipeline-stepper";
import { itemStatusBadge, runStatusBadge } from "@/components/runs/run-status-badge";
import { useAdvancedMode } from "@/lib/advanced-mode";
import {
  cancelRun,
  getRun,
  isCancellableRunStatus,
  isResumableRunStatus,
  isTerminalRunStatus,
  listRunItems,
  listRunVerify,
  resumeRun,
  runProgressStreamUrl,
  type RunProgressEvent,
  type RunStatus,
  type TransferItem,
} from "@/lib/api";
import { formatBytes, formatDate, formatSpeed, percentOf } from "@/lib/format";
import { queryKeys } from "@/lib/query-keys";
import { containerVariants, itemVariants } from "@/lib/motion";

/** Reasonable reconciliation cadence while a run is in flight — the SSE
 * stream (not this poll) drives the live byte counter; this is just the
 * safety-net for status/items transitions. */
const POLL_INTERVAL_MS = 4_000;

const itemColumnHelper = createColumnHelper<TransferItem>();

export function RunView({ runId }: { runId: string }) {
  const queryClient = useQueryClient();
  const { advanced } = useAdvancedMode();
  const reduceMotion = useReducedMotion();
  const [liveProgress, setLiveProgress] = useState<Record<string, RunProgressEvent>>({});

  const runQuery = useQuery({
    queryKey: queryKeys.run(runId),
    queryFn: () => getRun(runId),
    refetchInterval: (query) => (isTerminalRunStatus(query.state.data?.status) ? false : POLL_INTERVAL_MS),
  });

  const status: RunStatus | undefined = runQuery.data?.status;
  const terminal = isTerminalRunStatus(status);

  const itemsQuery = useQuery({
    queryKey: queryKeys.runItems(runId),
    queryFn: () => listRunItems(runId),
    refetchInterval: terminal ? false : POLL_INTERVAL_MS,
  });

  const verifyQuery = useQuery({
    queryKey: queryKeys.runVerify(runId),
    queryFn: () => listRunVerify(runId),
    enabled: terminal,
  });

  // Live progress via SSE — plain EventSource in a useEffect, per Phase 1
  // scope (TanStack Query has no native SSE support, and hand-rolling a
  // fetch()-based stream reader would be over-engineering this stub).
  useEffect(() => {
    if (isTerminalRunStatus(status)) return;

    const source = new EventSource(runProgressStreamUrl(runId));

    source.onmessage = (event) => {
      try {
        const payload = JSON.parse(event.data) as RunProgressEvent;
        setLiveProgress((prev) => ({ ...prev, [payload.key]: payload }));
      } catch {
        // Malformed frame — ignore. Stub-grade guard, not a protocol.
      }
    };

    // Native EventSource auto-reconnects on drop; nothing to do here beyond
    // not crashing. Once the run actually finishes, the next run-status poll
    // flips `status` terminal and this effect's cleanup closes the stream.
    source.onerror = () => {};

    return () => source.close();
  }, [runId, status]);

  // Final reconcile once the run reaches a terminal state, so item rows
  // reflect server truth rather than the last live-progress snapshot.
  useEffect(() => {
    if (terminal) {
      queryClient.invalidateQueries({ queryKey: queryKeys.runItems(runId) });
    }
    // Only when transitioning terminal, not on every render.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [terminal, runId]);

  const cancelMutation = useMutation({
    mutationFn: () => cancelRun(runId),
    onSuccess: () => {
      toast.success("Cancel requested");
      queryClient.invalidateQueries({ queryKey: queryKeys.run(runId) });
    },
    onError: (error) => toast.error(error instanceof Error ? error.message : "Failed to cancel run"),
  });

  const resumeMutation = useMutation({
    mutationFn: () => resumeRun(runId),
    onSuccess: () => {
      toast.success("Resume requested");
      queryClient.invalidateQueries({ queryKey: queryKeys.run(runId) });
    },
    onError: (error) => toast.error(error instanceof Error ? error.message : "Failed to resume run"),
  });

  // Merge live SSE progress over the polled item list, keyed by src_key —
  // this is what lets the byte counter update without re-polling
  // GET /runs/{id} constantly.
  const effectiveItems = useMemo(() => {
    const items = itemsQuery.data ?? [];
    return items.map((item) => {
      const live = liveProgress[item.src_key];
      if (!live) return item;
      return { ...item, bytes_done: live.bytes_done, size: live.bytes_total || item.size };
    });
  }, [itemsQuery.data, liveProgress]);

  const liveBytesDone = useMemo(
    () => effectiveItems.reduce((sum, item) => sum + (item.bytes_done ?? 0), 0),
    [effectiveItems],
  );
  const liveTotalBytes =
    runQuery.data?.total_bytes || effectiveItems.reduce((sum, item) => sum + (item.size ?? 0), 0);
  const liveSpeed = useMemo(
    () => Object.values(liveProgress).reduce((sum, p) => sum + (p.speed_bps ?? 0), 0),
    [liveProgress],
  );

  const itemColumns = useMemo(
    () => [
      itemColumnHelper.accessor("src_key", {
        header: "Key",
        cell: (info) => <span className="font-mono text-xs">{info.getValue()}</span>,
      }),
      itemColumnHelper.accessor("mode", {
        header: "Mode",
        cell: (info) => <span className="font-mono text-xs">{info.getValue()}</span>,
      }),
      itemColumnHelper.accessor("size", {
        header: "Size",
        cell: (info) => <span className="font-mono text-xs">{formatBytes(info.getValue())}</span>,
      }),
      itemColumnHelper.accessor("status", {
        header: "Status",
        cell: (info) => itemStatusBadge(info.getValue()),
      }),
      itemColumnHelper.display({
        id: "progress",
        header: "Progress",
        cell: ({ row }) => {
          const item = row.original;
          const pct = percentOf(item.bytes_done, item.size);
          return (
            <div className="flex items-center gap-2">
              <Progress value={pct} className="w-24" />
              <span className="w-10 text-right font-mono text-xs text-muted-foreground">{Math.round(pct)}%</span>
            </div>
          );
        },
      }),
    ],
    [],
  );

  const itemsTable = useReactTable({
    data: effectiveItems,
    columns: itemColumns,
    getCoreRowModel: getCoreRowModel(),
    getRowId: (row) => row.id,
  });

  const run = runQuery.data;
  const runFailedToLoad = runQuery.isError;

  return (
    <motion.div
      className="grid gap-6"
      variants={containerVariants}
      initial={reduceMotion ? "show" : "hidden"}
      animate="show"
    >
      <motion.div variants={itemVariants} className="flex flex-col gap-4 sm:flex-row sm:items-start sm:justify-between">
        <div>
          <Link
            href="/runs"
            className="inline-flex items-center gap-1 text-sm text-muted-foreground hover:text-foreground"
          >
            <ArrowLeft className="size-3.5" /> Runs
          </Link>
          <h1 className="font-heading flex flex-wrap items-center gap-2 text-2xl font-semibold tracking-tight">
            <PlayCircle className="size-6 text-primary" /> Run
            {/* A run id is data, always shown as such — the advanced switch
                only controls whether it's the full uuid or a short prefix. */}
            <span className="font-mono text-base font-normal text-muted-foreground">
              {advanced ? runId : `${runId.slice(0, 8)}…`}
            </span>
          </h1>
        </div>
        <div className="flex gap-2">
          <Button
            variant="outline"
            onClick={() => cancelMutation.mutate()}
            disabled={!isCancellableRunStatus(run?.status) || cancelMutation.isPending}
          >
            Cancel
          </Button>
          <Button
            onClick={() => resumeMutation.mutate()}
            disabled={!isResumableRunStatus(run?.status) || resumeMutation.isPending}
          >
            Resume
          </Button>
        </div>
      </motion.div>

      {/* A failed GET /runs/{id} used to render as a plausible page: an
          "unknown" badge and a row of zeros. The toast is long gone by the
          time anyone reads it, so the failure gets said out loud here. */}
      {runFailedToLoad ? (
        <motion.div variants={itemVariants}>
          <InlineError
            title="Could not load this run"
            error={runQuery.error}
            detail={
              <>
                Run <span className="font-mono">{runId}</span> could not be read. It may have been removed with its
                job — deleting a job cascade-deletes its runs.
              </>
            }
          />
        </motion.div>
      ) : null}

      <motion.div variants={itemVariants}>
        <Card>
          <CardContent className="pt-2">
            <PipelineStepper status={run?.status} />
          </CardContent>
        </Card>
      </motion.div>

      <motion.div variants={itemVariants}>
        <Tabs defaultValue="overview">
          <TabsList className="w-full overflow-x-auto sm:w-fit">
            <TabsTrigger value="overview">Overview</TabsTrigger>
            <TabsTrigger value="items">Items</TabsTrigger>
            <TabsTrigger value="verify" disabled={!terminal}>
              Verification
            </TabsTrigger>
          </TabsList>

          <TabsContent value="overview" className="grid gap-4 py-3">
            <Card>
              <CardHeader>
                <CardTitle className="flex flex-wrap items-center gap-2 text-base">
                  {runQuery.isLoading ? (
                    <Skeleton className="h-5 w-24" />
                  ) : (
                    runStatusBadge(run?.status ?? "unknown")
                  )}
                  <span className="text-sm font-normal text-muted-foreground">
                    transport <span className="font-mono">{run?.transport || "—"}</span>
                    {advanced && (
                      <>
                        {" · "}job <span className="font-mono">{run?.job_id ?? "—"}</span>
                      </>
                    )}
                  </span>
                </CardTitle>
              </CardHeader>
              <CardContent className="grid gap-4">
                <div className="grid gap-1.5">
                  <div className="flex flex-wrap items-center justify-between gap-2 text-sm">
                    <span className="font-mono">
                      {formatBytes(liveBytesDone)} / {formatBytes(liveTotalBytes)}
                    </span>
                    <span className="flex items-center gap-1.5 text-muted-foreground">
                      <span className="font-mono">
                        {run?.items_done ?? 0} / {run?.items_total ?? 0}
                      </span>{" "}
                      items
                      {liveSpeed > 0 && (
                        <>
                          {" · "}
                          {/* Bytes actually moving right now — the one number
                              on this page that is live, so it gets signal. */}
                          <span className="relative flex size-2">
                            <span className="absolute inline-flex h-full w-full animate-ping rounded-full bg-signal opacity-75" />
                            <span className="relative inline-flex size-2 rounded-full bg-signal" />
                          </span>
                          <span className="font-mono text-signal">{formatSpeed(liveSpeed)}</span>
                        </>
                      )}
                    </span>
                  </div>
                  <Progress value={percentOf(liveBytesDone, liveTotalBytes)} />
                </div>

                {run?.error && (
                  <InlineError title="This run reported an error" detail={run.error} />
                )}

                <div className="grid grid-cols-2 gap-4 text-sm sm:grid-cols-4">
                  <div>
                    <div className="font-heading text-xs uppercase text-muted-foreground">Started</div>
                    <div className="font-mono text-xs">{formatDate(run?.started_at)}</div>
                  </div>
                  <div>
                    <div className="font-heading text-xs uppercase text-muted-foreground">Finished</div>
                    <div className="font-mono text-xs">{formatDate(run?.finished_at)}</div>
                  </div>
                </div>
              </CardContent>
            </Card>
          </TabsContent>

          <TabsContent value="items" className="grid gap-4 py-3">
            {itemsQuery.isError ? (
              <InlineError title="Could not load transfer items" error={itemsQuery.error} />
            ) : null}
            <div className="min-w-0 rounded-md border">
              <Table>
                <TableHeader>
                  {itemsTable.getHeaderGroups().map((headerGroup) => (
                    <TableRow key={headerGroup.id}>
                      {headerGroup.headers.map((header) => (
                        <TableHead key={header.id}>
                          {header.isPlaceholder
                            ? null
                            : flexRender(header.column.columnDef.header, header.getContext())}
                        </TableHead>
                      ))}
                    </TableRow>
                  ))}
                </TableHeader>
                <TableBody>
                  {itemsQuery.isLoading ? (
                    Array.from({ length: 3 }).map((_, i) => (
                      <TableRow key={i}>
                        {itemColumns.map((_, j) => (
                          <TableCell key={j}>
                            <Skeleton className="h-4 w-full" />
                          </TableCell>
                        ))}
                      </TableRow>
                    ))
                  ) : itemsTable.getRowModel().rows.length === 0 ? (
                    <TableRow className="hover:bg-transparent">
                      <TableCell colSpan={itemColumns.length}>
                        <EmptyState
                          icon={Files}
                          title="No transfer items"
                          description="Items appear once the run's plan stage has enumerated the source. A run that skipped everything (nothing changed) legitimately has none."
                        />
                      </TableCell>
                    </TableRow>
                  ) : (
                    itemsTable.getRowModel().rows.map((row) => (
                      <TableRow key={row.id}>
                        {row.getVisibleCells().map((cell) => (
                          <TableCell key={cell.id}>{flexRender(cell.column.columnDef.cell, cell.getContext())}</TableCell>
                        ))}
                      </TableRow>
                    ))
                  )}
                </TableBody>
              </Table>
            </div>
          </TabsContent>

          <TabsContent value="verify" className="grid gap-4 py-3">
            {verifyQuery.isError ? (
              <InlineError title="Could not load verification results" error={verifyQuery.error} />
            ) : null}
            <div className="min-w-0 rounded-md border">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Item</TableHead>
                    <TableHead>Level</TableHead>
                    <TableHead>Method</TableHead>
                    <TableHead>Result</TableHead>
                    <TableHead>Detail</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {verifyQuery.isLoading ? (
                    Array.from({ length: 3 }).map((_, i) => (
                      <TableRow key={i}>
                        {Array.from({ length: 5 }).map((_, j) => (
                          <TableCell key={j}>
                            <Skeleton className="h-4 w-full" />
                          </TableCell>
                        ))}
                      </TableRow>
                    ))
                  ) : (verifyQuery.data ?? []).length === 0 ? (
                    <TableRow className="hover:bg-transparent">
                      <TableCell colSpan={5}>
                        <EmptyState
                          icon={FileCheck2}
                          title="No verification results"
                          description="Verification runs after the transfer stage. A job with verify mode “none” records nothing here by design."
                        />
                      </TableCell>
                    </TableRow>
                  ) : (
                    (verifyQuery.data ?? []).map((result, i) => (
                      <TableRow key={`${result.item_id}-${i}`}>
                        <TableCell className="font-mono text-xs">{result.item_id}</TableCell>
                        <TableCell className="font-mono text-xs">{result.level}</TableCell>
                        <TableCell className="font-mono text-xs">{result.method}</TableCell>
                        <TableCell>
                          {result.ok ? (
                            <Badge className="border-emerald-500/30 bg-emerald-500/15 text-emerald-600 hover:bg-emerald-500/25">
                              ok
                            </Badge>
                          ) : (
                            <Badge variant="destructive">failed</Badge>
                          )}
                        </TableCell>
                        <TableCell className="text-muted-foreground">{result.detail ?? "—"}</TableCell>
                      </TableRow>
                    ))
                  )}
                </TableBody>
              </Table>
            </div>
          </TabsContent>
        </Tabs>
      </motion.div>
    </motion.div>
  );
}
