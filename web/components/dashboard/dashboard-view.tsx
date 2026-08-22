"use client";

import { useState } from "react";
import Link from "next/link";
import { useQuery } from "@tanstack/react-query";
import { motion, useReducedMotion, type Variants } from "motion/react";
import {
  Activity,
  ArrowRight,
  Boxes,
  CheckCircle2,
  Clock,
  HardDrive,
  LayoutDashboard,
  ListChecks,
  Network,
  PlayCircle,
  Plus,
  RefreshCw,
  Server,
  ShieldAlert,
  Sparkles,
  TrendingUp,
  XCircle,
} from "lucide-react";

import {
  listConnectorConfigs,
  listConnectors,
  listJobs,
  listRuns,
  type Job,
  type Run,
} from "@/lib/api";
import { formatBytes, formatDate } from "@/lib/format";
import { queryKeys } from "@/lib/query-keys";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Badge } from "@/components/ui/badge";
import { Skeleton } from "@/components/ui/skeleton";
import { NewJobSheet } from "@/components/jobs/new-job-sheet";
import { SavedRemotesSheet } from "@/components/connectors/saved-remotes-sheet";
// Status colors now live in one place shared with /runs — see the doc
// comment there for why they can't be per-view any more.
import { runStatusBadge } from "@/components/runs/run-status-badge";

// One staggered reveal on load, per the frontend-design skill's guidance:
// a single well-orchestrated entrance beats scattered per-element
// micro-interactions. Distance and duration are small on purpose — this is
// an operational dashboard someone checks a dozen times a day, not a
// landing page; the animation should read as "polish," not "wait for it."
const containerVariants: Variants = {
  hidden: {},
  show: { transition: { staggerChildren: 0.06 } },
};
const itemVariants: Variants = {
  hidden: { opacity: 0, y: 8 },
  show: { opacity: 1, y: 0, transition: { duration: 0.35, ease: [0.16, 1, 0.3, 1] } },
};

export function DashboardView() {
  const [newJobOpen, setNewJobOpen] = useState(false);
  const reduceMotion = useReducedMotion();

  const { data: jobs, isLoading: isLoadingJobs } = useQuery({
    queryKey: queryKeys.jobs,
    queryFn: listJobs,
    refetchInterval: 10_000,
  });

  const { data: runs, isLoading: isLoadingRuns } = useQuery<Run[]>({
    queryKey: queryKeys.runs(),
    queryFn: () => listRuns(),
    refetchInterval: 5_000,
  });

  const { data: remotes, isLoading: isLoadingRemotes } = useQuery({
    queryKey: ["connector-configs"],
    queryFn: listConnectorConfigs,
  });

  const {
    data: connectors,
    isError: connectorsFailed,
    isLoading: isLoadingConnectors,
  } = useQuery({
    queryKey: queryKeys.connectors,
    queryFn: listConnectors,
  });

  const runsList: Run[] = Array.isArray(runs) ? runs : [];

  // Analytics calculations
  const totalJobsCount = jobs?.length || 0;
  const activeRunsCount = runsList.filter((r) => r.status === "running" || r.status === "planned").length;
  const completedRunsCount = runsList.filter((r) => r.status === "completed" || (r.status as string) === "done").length;
  const totalBytesMoved = runsList.reduce((acc, r) => acc + (r.bytes_done || 0), 0);
  const savedRemotesCount = remotes?.length || 0;
  // No `|| 20` fallback here. A hardcoded default made an unresolved (or
  // failed) query render as a plausible-looking real number — and since the
  // build genuinely had 20 connectors at the time, it masked the fact that
  // none of these queries were resolving at all.
  const totalProtocolsCount = connectors?.length;
  // The daemon's own /healthz is not reachable from the browser: next.config.ts
  // only proxies /api/v1/*, so anything else resolves against Next itself.
  // Whether a real /api/v1 call succeeded is therefore the honest liveness
  // signal available here, rather than a badge that always claims "Healthy".
  const daemonReachable = connectorsFailed ? false : connectors !== undefined ? true : null;

  // Job ID lookup for recent runs table
  const jobMap = new Map<string, Job>();
  jobs?.forEach((j) => jobMap.set(j.id, j));

  const recentRuns = runsList.slice(0, 6);

  return (
    <motion.div
      className="space-y-6"
      variants={containerVariants}
      initial={reduceMotion ? "show" : "hidden"}
      animate="show"
    >
      {/* Header Banner */}
      <motion.div variants={itemVariants} className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="font-heading flex items-center gap-2 text-2xl font-semibold tracking-tight">
            <LayoutDashboard className="size-6 text-primary" /> Dashboard
          </h1>
          <p className="text-sm text-muted-foreground">
            Migration jobs, live run progress, and connector health across your Movexa deployment.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Button onClick={() => setNewJobOpen(true)} size="sm">
            <Plus className="mr-1.5 size-4" /> New Migration Job
          </Button>
          <SavedRemotesSheet />
          <Button variant="outline" size="sm" render={<Link href="/runs" />}>
            All Runs <ArrowRight className="ml-1 size-3.5" />
          </Button>
        </div>
      </motion.div>

      <NewJobSheet open={newJobOpen} onOpenChange={setNewJobOpen} hideTrigger />

      {/* KPI Cards Grid */}
      <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
        <motion.div variants={itemVariants}>
          <Card className="transition-colors hover:border-primary/40">
            <CardHeader className="flex flex-row items-center justify-between pb-2">
              <CardTitle className="text-sm font-medium">Migration Jobs</CardTitle>
              <ListChecks className="size-4 text-primary" />
            </CardHeader>
            <CardContent>
              <div className="font-heading text-2xl font-semibold">
                {isLoadingJobs ? <Skeleton className="h-8 w-16" /> : totalJobsCount}
              </div>
              <p className="mt-1 text-xs text-muted-foreground">Configured transfer definitions</p>
            </CardContent>
          </Card>
        </motion.div>

        <motion.div variants={itemVariants}>
          <Card className="transition-colors hover:border-primary/40">
            <CardHeader className="flex flex-row items-center justify-between pb-2">
              <CardTitle className="text-sm font-medium">Active / Pending Runs</CardTitle>
              <Activity className="size-4 text-signal" />
            </CardHeader>
            <CardContent>
              <div className="font-heading flex items-center gap-2 text-2xl font-semibold">
                {isLoadingRuns ? (
                  <Skeleton className="h-8 w-16" />
                ) : (
                  <>
                    <span>{activeRunsCount}</span>
                    {activeRunsCount > 0 && (
                      <span className="relative flex size-2.5">
                        <span className="absolute inline-flex h-full w-full animate-ping rounded-full bg-signal opacity-75" />
                        <span className="relative inline-flex size-2.5 rounded-full bg-signal" />
                      </span>
                    )}
                  </>
                )}
              </div>
              <p className="mt-1 text-xs text-muted-foreground">{completedRunsCount} runs completed successfully</p>
            </CardContent>
          </Card>
        </motion.div>

        <motion.div variants={itemVariants}>
          <Card className="transition-colors hover:border-primary/40">
            <CardHeader className="flex flex-row items-center justify-between pb-2">
              <CardTitle className="text-sm font-medium">Total Data Moved</CardTitle>
              <HardDrive className="size-4 text-emerald-500" />
            </CardHeader>
            <CardContent>
              <div className="font-heading text-2xl font-semibold">
                {isLoadingRuns ? <Skeleton className="h-8 w-24" /> : formatBytes(totalBytesMoved)}
              </div>
              <p className="mt-1 text-xs text-muted-foreground">Across all completed transfer runs</p>
            </CardContent>
          </Card>
        </motion.div>

        <motion.div variants={itemVariants}>
          <Card className="transition-colors hover:border-primary/40">
            <CardHeader className="flex flex-row items-center justify-between pb-2">
              <CardTitle className="text-sm font-medium">Saved Remote Targets</CardTitle>
              <Server className="size-4 text-amber-500" />
            </CardHeader>
            <CardContent>
              <div className="font-heading text-2xl font-semibold">
                {isLoadingRemotes ? <Skeleton className="h-8 w-16" /> : savedRemotesCount}
              </div>
              <p className="mt-1 text-xs text-muted-foreground">S3, SFTP, Cloud & Database profiles</p>
            </CardContent>
          </Card>
        </motion.div>
      </div>

      {/* Main Dashboard Content Grid */}
      <motion.div variants={itemVariants} className="grid gap-6 lg:grid-cols-3">
        {/* Recent Runs Feed (2 columns) */}
        <Card className="lg:col-span-2">
          <CardHeader className="flex flex-row items-center justify-between pb-3">
            <div>
              <CardTitle className="text-base font-medium">Recent Migration Runs</CardTitle>
              <CardDescription>Latest execution status and progress across jobs</CardDescription>
            </div>
            <Button variant="ghost" size="sm" render={<Link href="/runs" />}>
              View All <ArrowRight className="ml-1 size-3.5" />
            </Button>
          </CardHeader>
          <CardContent>
            {isLoadingRuns ? (
              <div className="space-y-2">
                <Skeleton className="h-10 w-full" />
                <Skeleton className="h-10 w-full" />
                <Skeleton className="h-10 w-full" />
              </div>
            ) : recentRuns.length === 0 ? (
              <div className="py-10 text-center text-sm text-muted-foreground">
                <PlayCircle className="mx-auto size-8 text-muted-foreground/40" />
                <p className="mt-2 font-medium">No transfer runs executed yet.</p>
                <p className="text-xs">Create a job and click &quot;Run&quot; or &quot;Plan&quot; to start a migration.</p>
              </div>
            ) : (
              <div className="rounded-md border">
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Job</TableHead>
                      <TableHead>Status</TableHead>
                      <TableHead>Progress</TableHead>
                      <TableHead>Transport</TableHead>
                      <TableHead className="text-right">Details</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {recentRuns.map((r: Run) => {
                      const job = jobMap.get(r.job_id);
                      const percent = r.total_bytes > 0 ? Math.min(100, Math.round((r.bytes_done / r.total_bytes) * 100)) : 0;
                      return (
                        <TableRow key={r.id}>
                          <TableCell className="font-semibold">
                            <span className="truncate">{job?.name || r.job_id.substring(0, 8)}</span>
                          </TableCell>
                          <TableCell>{runStatusBadge(r.status)}</TableCell>
                          <TableCell>
                            <div className="w-32 space-y-1">
                              <div className="flex justify-between text-xs text-muted-foreground">
                                <span>{formatBytes(r.bytes_done)}</span>
                                <span>{percent}%</span>
                              </div>
                              <div className="h-1.5 w-full overflow-hidden rounded-full bg-secondary">
                                <div
                                  className="h-full bg-primary transition-all duration-300"
                                  style={{ width: `${percent}%` }}
                                />
                              </div>
                            </div>
                          </TableCell>
                          <TableCell className="font-mono text-xs text-muted-foreground">
                            {r.transport || "auto"}
                          </TableCell>
                          <TableCell className="text-right">
                            <Button variant="ghost" size="sm" render={<Link href={`/runs/${r.id}`} />}>
                              View
                            </Button>
                          </TableCell>
                        </TableRow>
                      );
                    })}
                  </TableBody>
                </Table>
              </div>
            )}
          </CardContent>
        </Card>

        {/* System & Connector Health (1 column) */}
        <div className="space-y-6">
          <Card>
            <CardHeader className="pb-3">
              <CardTitle className="text-base font-medium flex items-center gap-2">
                <Network className="size-4 text-primary" /> System Architecture
              </CardTitle>
              <CardDescription>Engine runtime and protocol status</CardDescription>
            </CardHeader>
            <CardContent className="space-y-4 text-sm">
              <div className="flex items-center justify-between rounded-md border p-3">
                <div className="flex items-center gap-2">
                  {daemonReachable === false ? (
                    <ShieldAlert className="size-4 text-destructive" />
                  ) : daemonReachable === null ? (
                    <Clock className="size-4 text-muted-foreground" />
                  ) : (
                    <CheckCircle2 className="size-4 text-emerald-500" />
                  )}
                  <span className="font-medium">Movexa Daemon</span>
                </div>
                {daemonReachable === false ? (
                  <Badge variant="destructive" className="text-xs">
                    Unreachable
                  </Badge>
                ) : daemonReachable === null ? (
                  <Badge variant="outline" className="text-xs text-muted-foreground">
                    Checking…
                  </Badge>
                ) : (
                  <Badge variant="outline" className="text-xs bg-emerald-500/10 text-emerald-600 border-emerald-500/20">
                    Reachable
                  </Badge>
                )}
              </div>

              <div className="flex items-center justify-between rounded-md border p-3">
                <div className="flex items-center gap-2">
                  <Boxes className="size-4 text-primary" />
                  <span className="font-medium">Compiled Connectors</span>
                </div>
                {totalProtocolsCount === undefined ? (
                  <Skeleton className="h-5 w-24" />
                ) : (
                  <Badge variant="secondary" className="font-mono text-xs">
                    {totalProtocolsCount} protocols
                  </Badge>
                )}
              </div>

              <div className="rounded-md bg-accent/50 p-3 text-xs text-muted-foreground space-y-1">
                <div className="font-semibold text-foreground flex items-center gap-1.5">
                  <Sparkles className="size-3.5 text-amber-500" /> Supported Protocol Stack
                </div>
                {/* Listed from the registry the daemon actually reports, not a
                    hand-maintained string — the previous hardcoded list had
                    drifted to 18 names against 25 registered connectors. */}
                {isLoadingConnectors ? (
                  <Skeleton className="h-8 w-full" />
                ) : connectors?.length ? (
                  <p className="font-mono leading-relaxed">
                    {connectors.map((c) => c.scheme).sort().join(", ")}
                  </p>
                ) : (
                  <p>Connector registry unavailable.</p>
                )}
              </div>

              <Button variant="outline" className="w-full text-xs" render={<Link href="/connectors" />}>
                Explore Connector Capability Matrix <ArrowRight className="ml-1 size-3" />
              </Button>
            </CardContent>
          </Card>
        </div>
      </motion.div>
    </motion.div>
  );
}
