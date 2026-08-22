"use client";

import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { motion, useReducedMotion } from "motion/react";
import { FileClock, RefreshCw, Search, SearchX, UserCheck } from "lucide-react";

import { listAuditLogs, type AuditLog } from "@/lib/api";
import { queryKeys } from "@/lib/query-keys";
import { containerVariants, itemVariants } from "@/lib/motion";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Badge } from "@/components/ui/badge";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Skeleton } from "@/components/ui/skeleton";
import { EmptyState, InlineError } from "@/components/empty-state";

export function AuditView() {
  const [targetFilter, setTargetFilter] = useState("");
  const [selectedLog, setSelectedLog] = useState<AuditLog | null>(null);
  const reduceMotion = useReducedMotion();

  const { data: logs, isLoading, error, refetch, isRefetching } = useQuery({
    queryKey: queryKeys.auditLogs({ target: targetFilter || undefined }),
    queryFn: () => listAuditLogs(targetFilter || undefined),
    refetchInterval: 10000,
  });

  return (
    <motion.div
      className="space-y-6"
      variants={containerVariants}
      initial={reduceMotion ? "show" : "hidden"}
      animate="show"
    >
      <motion.div variants={itemVariants} className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="font-heading flex items-center gap-2 text-2xl font-semibold tracking-tight">
            <FileClock className="size-6 text-primary" /> Audit Logs
          </h1>
          <p className="text-sm text-muted-foreground">
            Immutable journal of all administrative and mutating system operations.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="outline" size="sm" onClick={() => refetch()} disabled={isRefetching}>
            <RefreshCw className={`mr-2 size-4 ${isRefetching ? "animate-spin" : ""}`} /> Refresh
          </Button>
        </div>
      </motion.div>

      <motion.div variants={itemVariants}>
        <Card>
          <CardHeader className="pb-3">
            <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
              <div>
                <CardTitle className="text-base font-medium">Activity Trail</CardTitle>
                <CardDescription>
                  {logs?.length ? (
                    <>
                      <span className="font-mono">{logs.length}</span> most recent entries
                      {targetFilter ? (
                        <>
                          {" "}
                          matching <span className="font-mono">{targetFilter}</span>
                        </>
                      ) : null}
                    </>
                  ) : (
                    "Filtered by target resource or actor"
                  )}
                </CardDescription>
              </div>
              <div className="relative w-full sm:w-64">
                <Search className="absolute top-2.5 left-2.5 size-4 text-muted-foreground" />
                <Input
                  aria-label="Filter audit log by target or ID"
                  placeholder="target or ID…"
                  className="pl-8 font-mono text-sm"
                  value={targetFilter}
                  onChange={(e) => setTargetFilter(e.target.value)}
                />
              </div>
            </div>
          </CardHeader>
          <CardContent>
            {isLoading ? (
              <div className="space-y-2">
                <Skeleton className="h-10 w-full" />
                <Skeleton className="h-10 w-full" />
                <Skeleton className="h-10 w-full" />
              </div>
            ) : error ? (
              <InlineError
                title="Failed to load audit logs"
                error={error}
                detail="Nothing has been lost — the journal is append-only server-side; this view just couldn't read it."
              />
            ) : !logs || logs.length === 0 ? (
              <EmptyState
                icon={targetFilter ? SearchX : FileClock}
                title={targetFilter ? "No entries match that filter" : "No audit entries recorded yet"}
                description={
                  targetFilter ? (
                    <>
                      Nothing in the journal targets <span className="font-mono">{targetFilter}</span>. Clear the
                      filter to see everything.
                    </>
                  ) : (
                    "Every mutating operation — creating a job, starting or cancelling a run, saving or deleting a remote — appends a row here. Perform one and it will appear."
                  )
                }
                action={
                  targetFilter ? (
                    <Button variant="outline" size="sm" onClick={() => setTargetFilter("")}>
                      Clear filter
                    </Button>
                  ) : undefined
                }
              />
            ) : (
              <div className="rounded-md border">
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead className="w-[80px]">ID</TableHead>
                      <TableHead className="w-[180px]">Timestamp</TableHead>
                      <TableHead className="w-[120px]">Actor</TableHead>
                      <TableHead className="w-[160px]">Action</TableHead>
                      <TableHead>Target Resource</TableHead>
                      <TableHead className="text-right">Details</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {logs.map((log) => (
                      <TableRow key={log.id} className="cursor-pointer hover:bg-muted/50" onClick={() => setSelectedLog(log)}>
                        <TableCell className="font-mono text-xs text-muted-foreground">#{log.id}</TableCell>
                        <TableCell className="font-mono text-xs whitespace-nowrap text-muted-foreground">
                          {new Date(log.created_at).toLocaleString()}
                        </TableCell>
                        <TableCell>
                          <Badge variant="outline" className="gap-1 font-mono text-xs">
                            <UserCheck className="size-3 text-blue-500" /> {log.actor}
                          </Badge>
                        </TableCell>
                        <TableCell>
                          <Badge
                            variant={log.action.includes("delete") || log.action.includes("cancel") ? "destructive" : "secondary"}
                            className="font-mono text-xs"
                          >
                            {log.action}
                          </Badge>
                        </TableCell>
                        <TableCell className="font-mono text-xs">{log.target || "—"}</TableCell>
                        <TableCell className="text-right">
                          <Button variant="ghost" size="sm" onClick={() => setSelectedLog(log)}>
                            View JSON
                          </Button>
                        </TableCell>
                      </TableRow>
                    ))}
                  </TableBody>
                </Table>
              </div>
            )}
          </CardContent>
        </Card>
      </motion.div>

      <Dialog open={!!selectedLog} onOpenChange={(open) => !open && setSelectedLog(null)}>
        <DialogContent className="max-w-xl">
          <DialogHeader>
            <DialogTitle>
              Audit Log Entry <span className="font-mono">#{selectedLog?.id}</span>
            </DialogTitle>
            <DialogDescription>
              Recorded action <span className="font-mono font-semibold text-foreground">{selectedLog?.action}</span> by{" "}
              <span className="font-mono">{selectedLog?.actor}</span>
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-4">
            <div className="grid grid-cols-1 gap-2 text-xs sm:grid-cols-2">
              <div>
                <span className="text-muted-foreground">Timestamp:</span>{" "}
                <span className="font-mono">{selectedLog?.created_at}</span>
              </div>
              <div>
                <span className="text-muted-foreground">Target:</span>{" "}
                <span className="font-mono">{selectedLog?.target || "—"}</span>
              </div>
            </div>
            <div className="rounded-md bg-muted p-3">
              <pre className="overflow-x-auto font-mono text-xs">
                {JSON.stringify(selectedLog?.meta ?? {}, null, 2)}
              </pre>
            </div>
          </div>
        </DialogContent>
      </Dialog>
    </motion.div>
  );
}
