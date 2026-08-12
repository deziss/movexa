"use client";

import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { FileClock, RefreshCw, Search, ShieldAlert, UserCheck } from "lucide-react";

import { listAuditLogs, type AuditLog } from "@/lib/api";
import { queryKeys } from "@/lib/query-keys";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Badge } from "@/components/ui/badge";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Dialog, DialogContent, DialogDescription, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Skeleton } from "@/components/ui/skeleton";

export function AuditView() {
  const [targetFilter, setTargetFilter] = useState("");
  const [selectedLog, setSelectedLog] = useState<AuditLog | null>(null);

  const { data: logs, isLoading, error, refetch, isRefetching } = useQuery({
    queryKey: queryKeys.auditLogs({ target: targetFilter || undefined }),
    queryFn: () => listAuditLogs(targetFilter || undefined),
    refetchInterval: 10000,
  });

  return (
    <div className="space-y-6">
      <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="text-2xl font-bold tracking-tight flex items-center gap-2">
            <FileClock className="size-6 text-primary" /> Audit Logs
          </h1>
          <p className="text-sm text-muted-foreground">
            Immutable journal of all administrative and mutating system operations.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="outline" size="sm" onClick={() => refetch()} disabled={isRefetching}>
            <RefreshCw className={`size-4 mr-2 ${isRefetching ? "animate-spin" : ""}`} /> Refresh
          </Button>
        </div>
      </div>

      <Card>
        <CardHeader className="pb-3">
          <div className="flex items-center justify-between gap-4">
            <div>
              <CardTitle className="text-base font-medium">Activity Trail</CardTitle>
              <CardDescription>Filtered by target resource or actor</CardDescription>
            </div>
            <div className="relative w-64">
              <Search className="absolute left-2.5 top-2.5 size-4 text-muted-foreground" />
              <Input
                placeholder="Filter by target or ID..."
                className="pl-8 text-sm"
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
            <div className="flex items-center gap-2 rounded-md bg-destructive/15 p-3 text-sm text-destructive">
              <ShieldAlert className="size-4" /> Failed to load audit logs: {(error as Error).message}
            </div>
          ) : !logs || logs.length === 0 ? (
            <div className="py-12 text-center text-sm text-muted-foreground">
              No audit log entries found matching your filter criteria.
            </div>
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
                      <TableCell className="text-xs text-muted-foreground whitespace-nowrap">
                        {new Date(log.created_at).toLocaleString()}
                      </TableCell>
                      <TableCell>
                        <Badge variant="outline" className="gap-1 font-mono text-xs">
                          <UserCheck className="size-3 text-blue-500" /> {log.actor}
                        </Badge>
                      </TableCell>
                      <TableCell>
                        <Badge variant={log.action.includes("delete") || log.action.includes("cancel") ? "destructive" : "secondary"}>
                          {log.action}
                        </Badge>
                      </TableCell>
                      <TableCell className="font-mono text-xs">{log.target || "-"}</TableCell>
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

      <Dialog open={!!selectedLog} onOpenChange={(open) => !open && setSelectedLog(null)}>
        <DialogContent className="max-w-xl">
          <DialogHeader>
            <DialogTitle>Audit Log Entry #{selectedLog?.id}</DialogTitle>
            <DialogDescription>
              Recorded action <span className="font-semibold text-foreground">{selectedLog?.action}</span> by {selectedLog?.actor}
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-4">
            <div className="grid grid-cols-2 gap-2 text-xs">
              <div>
                <span className="text-muted-foreground">Timestamp:</span> {selectedLog?.created_at}
              </div>
              <div>
                <span className="text-muted-foreground">Target:</span> {selectedLog?.target || "-"}
              </div>
            </div>
            <div className="rounded-md bg-muted p-3">
              <pre className="font-mono text-xs overflow-x-auto">
                {JSON.stringify(selectedLog?.meta ?? {}, null, 2)}
              </pre>
            </div>
          </div>
        </DialogContent>
      </Dialog>
    </div>
  );
}
