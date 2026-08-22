"use client";

import Link from "next/link";
import { useQuery } from "@tanstack/react-query";
import { createColumnHelper, flexRender, getCoreRowModel, useReactTable } from "@tanstack/react-table";
import { motion, useReducedMotion } from "motion/react";
import { ListChecks, PlayCircle } from "lucide-react";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Skeleton } from "@/components/ui/skeleton";
import { Progress } from "@/components/ui/progress";
import { Button } from "@/components/ui/button";
import { EmptyState, InlineError } from "@/components/empty-state";
import { runStatusBadge } from "@/components/runs/run-status-badge";
import { listRuns, listJobs, type Run } from "@/lib/api";
import { formatBytes, formatDate, percentOf } from "@/lib/format";
import { queryKeys } from "@/lib/query-keys";
import { containerVariants, itemVariants } from "@/lib/motion";
import { useAdvancedMode } from "@/lib/advanced-mode";

const columnHelper = createColumnHelper<Run>();

export function RunsView() {
  const { advanced } = useAdvancedMode();
  const reduceMotion = useReducedMotion();

  const runsQuery = useQuery({
    queryKey: queryKeys.runs(),
    queryFn: () => listRuns(),
    refetchInterval: 10_000,
  });
  const jobsQuery = useQuery({ queryKey: queryKeys.jobs, queryFn: listJobs });

  const jobNameById = new Map((jobsQuery.data ?? []).map((j) => [j.id, j.name]));

  const columns = [
    columnHelper.accessor("job_id", {
      header: "Job",
      cell: (info) =>
        jobsQuery.isLoading ? (
          <Skeleton className="h-4 w-20" />
        ) : (
          jobNameById.get(info.getValue()) ?? (
            // A run whose job row is gone. Deleting a job cascade-deletes its
            // runs on the backend, so this is a narrow window rather than a
            // permanent state — still, showing the raw job_id is more useful
            // than "deleted" alone when it does happen.
            <span className="text-muted-foreground italic">
              deleted job <span className="font-mono text-xs not-italic">{info.getValue().slice(0, 8)}</span>
            </span>
          )
        ),
    }),
    columnHelper.accessor("status", {
      header: "Status",
      cell: (info) => runStatusBadge(info.getValue()),
    }),
    columnHelper.accessor("transport", {
      header: "Transport",
      cell: (info) =>
        info.getValue() ? (
          <span className="font-mono text-xs">{info.getValue()}</span>
        ) : (
          <span className="text-muted-foreground">—</span>
        ),
    }),
    columnHelper.display({
      id: "progress",
      header: "Progress",
      cell: ({ row }) => {
        const r = row.original;
        const pct = percentOf(r.bytes_done, r.total_bytes);
        return (
          <div className="flex items-center gap-2">
            <Progress value={pct} className="w-24 shrink-0" />
            {/* No fixed width here: in the mono face "293.0 KB / 293.0 KB"
                is wider than the old w-24/w-28 box and spilled over the
                Started column. Let the cell size to the number instead. */}
            <span className="text-right font-mono text-xs whitespace-nowrap text-muted-foreground">
              {formatBytes(r.bytes_done)} / {formatBytes(r.total_bytes)}
            </span>
          </div>
        );
      },
    }),
    columnHelper.accessor("started_at", {
      header: "Started",
      cell: (info) => <span className="font-mono text-xs text-muted-foreground">{formatDate(info.getValue())}</span>,
    }),
    ...(advanced
      ? [
          columnHelper.accessor("id", {
            header: "Run ID",
            cell: (info) => <span className="font-mono text-xs text-muted-foreground">{info.getValue()}</span>,
          }),
        ]
      : []),
    columnHelper.display({
      id: "actions",
      header: () => <span className="sr-only">Actions</span>,
      cell: ({ row }) => (
        <Link href={`/runs/${row.original.id}`} className="text-sm text-primary hover:underline">
          View →
        </Link>
      ),
    }),
  ];

  const table = useReactTable({
    data: runsQuery.data ?? [],
    columns,
    getCoreRowModel: getCoreRowModel(),
    getRowId: (row) => row.id,
  });

  return (
    <motion.div
      className="grid gap-4"
      variants={containerVariants}
      initial={reduceMotion ? "show" : "hidden"}
      animate="show"
    >
      <motion.div variants={itemVariants} className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="font-heading flex items-center gap-2 text-2xl font-semibold tracking-tight">
            <PlayCircle className="size-6 text-primary" /> Runs
          </h1>
          <p className="text-sm text-muted-foreground">
            Every migration run across all jobs, most recent first.
          </p>
        </div>
        {!runsQuery.isLoading && !runsQuery.isError && runsQuery.data?.length ? (
          <span className="font-mono text-xs text-muted-foreground">{runsQuery.data.length} runs</span>
        ) : null}
      </motion.div>

      {/* The global toast fires once and then it's gone; a table that simply
          stays empty after a failed fetch is indistinguishable from "no runs
          yet," so the error gets its own persistent block. */}
      {runsQuery.isError ? (
        <motion.div variants={itemVariants}>
          <InlineError
            title="Could not load runs"
            error={runsQuery.error}
            detail="The runs table below is showing whatever was last fetched, which may be nothing."
          />
        </motion.div>
      ) : null}

      <motion.div variants={itemVariants} className="min-w-0 rounded-md border">
        <Table>
          <TableHeader>
            {table.getHeaderGroups().map((headerGroup) => (
              <TableRow key={headerGroup.id}>
                {headerGroup.headers.map((header) => (
                  <TableHead key={header.id}>
                    {header.isPlaceholder ? null : flexRender(header.column.columnDef.header, header.getContext())}
                  </TableHead>
                ))}
              </TableRow>
            ))}
          </TableHeader>
          <TableBody>
            {runsQuery.isLoading ? (
              Array.from({ length: 4 }).map((_, i) => (
                <TableRow key={i}>
                  {columns.map((_, j) => (
                    <TableCell key={j}>
                      <Skeleton className="h-4 w-full" />
                    </TableCell>
                  ))}
                </TableRow>
              ))
            ) : table.getRowModel().rows.length === 0 ? (
              <TableRow className="hover:bg-transparent">
                <TableCell colSpan={columns.length}>
                  <EmptyState
                    icon={PlayCircle}
                    title={runsQuery.isError ? "No runs to show" : "No transfer runs executed yet"}
                    description="A run is created when you Plan or Run a migration job. Every plan, transfer, and verification pass shows up here."
                    action={
                      <Button size="sm" variant="outline" render={<Link href="/" />}>
                        <ListChecks className="mr-1.5 size-3.5" /> Go to Jobs
                      </Button>
                    }
                  />
                </TableCell>
              </TableRow>
            ) : (
              table.getRowModel().rows.map((row) => (
                <TableRow key={row.id}>
                  {row.getVisibleCells().map((cell) => (
                    <TableCell key={cell.id}>{flexRender(cell.column.columnDef.cell, cell.getContext())}</TableCell>
                  ))}
                </TableRow>
              ))
            )}
          </TableBody>
        </Table>
      </motion.div>
    </motion.div>
  );
}
