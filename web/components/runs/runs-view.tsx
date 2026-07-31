"use client";

import Link from "next/link";
import { useQuery } from "@tanstack/react-query";
import { createColumnHelper, flexRender, getCoreRowModel, useReactTable } from "@tanstack/react-table";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Skeleton } from "@/components/ui/skeleton";
import { Badge } from "@/components/ui/badge";
import { Progress } from "@/components/ui/progress";
import { listRuns, listJobs, type Run } from "@/lib/api";
import { formatBytes, formatDate, percentOf } from "@/lib/format";
import { queryKeys } from "@/lib/query-keys";
import { useAdvancedMode } from "@/lib/advanced-mode";

function statusVariant(status: string): "default" | "secondary" | "destructive" | "outline" {
  if (status === "done") return "default";
  if (status === "failed" || status === "cancelled" || status === "canceled") return "destructive";
  if (status === "running" || status === "verifying") return "secondary";
  return "outline";
}

const columnHelper = createColumnHelper<Run>();

export function RunsView() {
  const { advanced } = useAdvancedMode();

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
            <span className="text-muted-foreground italic">deleted job</span>
          )
        ),
    }),
    columnHelper.accessor("status", {
      header: "Status",
      cell: (info) => <Badge variant={statusVariant(info.getValue())}>{info.getValue()}</Badge>,
    }),
    columnHelper.accessor("transport", {
      header: "Transport",
      cell: (info) => info.getValue() || <span className="text-muted-foreground">—</span>,
    }),
    columnHelper.display({
      id: "progress",
      header: "Progress",
      cell: ({ row }) => {
        const r = row.original;
        const pct = percentOf(r.bytes_done, r.total_bytes);
        return (
          <div className="flex items-center gap-2">
            <Progress value={pct} className="w-24" />
            <span className="w-24 text-right text-xs text-muted-foreground">
              {formatBytes(r.bytes_done)} / {formatBytes(r.total_bytes)}
            </span>
          </div>
        );
      },
    }),
    columnHelper.accessor("started_at", {
      header: "Started",
      cell: (info) => formatDate(info.getValue()),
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
    <div className="grid gap-4">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Runs</h1>
        <p className="text-sm text-muted-foreground">
          Every migration run across all jobs, most recent first.
        </p>
      </div>

      <div className="rounded-md border">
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
            ) : runsQuery.isError ? (
              <TableRow>
                <TableCell colSpan={columns.length} className="text-center text-destructive">
                  {runsQuery.error instanceof Error ? runsQuery.error.message : "Failed to load runs."}
                </TableCell>
              </TableRow>
            ) : table.getRowModel().rows.length === 0 ? (
              <TableRow>
                <TableCell colSpan={columns.length} className="text-center text-muted-foreground">
                  No runs yet. Run a job from the Jobs page to see it here.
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
      </div>
    </div>
  );
}
