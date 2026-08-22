"use client";

import { useQuery } from "@tanstack/react-query";
import { createColumnHelper, flexRender, getCoreRowModel, useReactTable } from "@tanstack/react-table";
import { motion, useReducedMotion } from "motion/react";
import { ListChecks } from "lucide-react";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Skeleton } from "@/components/ui/skeleton";
import { Badge } from "@/components/ui/badge";
import { EmptyState, InlineError } from "@/components/empty-state";
import { listJobs, type Job } from "@/lib/api";
import { formatDate } from "@/lib/format";
import { queryKeys } from "@/lib/query-keys";
import { containerVariants, itemVariants } from "@/lib/motion";
import { NewJobSheet } from "@/components/jobs/new-job-sheet";
import { JobRowActions } from "@/components/jobs/job-row-actions";

const columnHelper = createColumnHelper<Job>();

const columns = [
  columnHelper.accessor("name", {
    header: "Name",
    cell: (info) => <span className="font-medium">{info.getValue()}</span>,
  }),
  columnHelper.accessor((row) => row.spec?.mode, {
    id: "mode",
    header: "Mode",
    cell: (info) => <Badge variant="secondary">{info.getValue() ?? "oneshot"}</Badge>,
  }),
  columnHelper.accessor((row) => row.spec?.transport, {
    id: "transport",
    header: "Transport",
    cell: (info) => <span className="font-mono text-xs">{info.getValue() || "auto"}</span>,
  }),
  columnHelper.accessor("schedule", {
    header: "Schedule",
    // A cron expression is literally data — mono, so `0 3 * * *` reads as one.
    cell: (info) =>
      info.getValue() ? (
        <span className="font-mono text-xs">{info.getValue()}</span>
      ) : (
        <span className="text-muted-foreground">manual</span>
      ),
  }),
  columnHelper.accessor("created_at", {
    header: "Created",
    cell: (info) => <span className="font-mono text-xs text-muted-foreground">{formatDate(info.getValue())}</span>,
  }),
  columnHelper.display({
    id: "actions",
    header: () => <span className="sr-only">Actions</span>,
    cell: ({ row }) => <JobRowActions job={row.original} />,
  }),
];

export function JobsView() {
  const reduceMotion = useReducedMotion();
  const {
    data: jobs,
    isLoading,
    isError,
    error,
  } = useQuery({
    queryKey: queryKeys.jobs,
    queryFn: listJobs,
    refetchInterval: 15_000,
  });

  const table = useReactTable({
    data: jobs ?? [],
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
            <ListChecks className="size-6 text-primary" /> Jobs
          </h1>
          <p className="text-sm text-muted-foreground">
            Migration job definitions. Plan previews the diff, Run starts a transfer.
          </p>
        </div>
        <div className="flex items-center gap-2">
          {!isLoading && !isError && jobs?.length ? (
            <span className="font-mono text-xs text-muted-foreground">{jobs.length} jobs</span>
          ) : null}
          <NewJobSheet />
        </div>
      </motion.div>

      {isError ? (
        <motion.div variants={itemVariants}>
          <InlineError
            title="Could not load jobs"
            error={error}
            detail="Nothing has been deleted — this list just couldn't be fetched. Check that movexad is running and reachable."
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
            {isLoading ? (
              Array.from({ length: 3 }).map((_, i) => (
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
                    icon={ListChecks}
                    title={isError ? "No jobs to show" : "No migration jobs yet"}
                    description="A job pairs a source URI with a destination URI and the rules for keeping them in sync. Create one, then Plan it to preview the diff before any bytes move."
                    action={<NewJobSheet />}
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
