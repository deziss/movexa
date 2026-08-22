"use client";

import { useState } from "react";
import { useRouter } from "next/navigation";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
  AlertDialogTrigger,
} from "@/components/ui/alert-dialog";
import {
  Dialog,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Badge } from "@/components/ui/badge";
import { Button, buttonVariants } from "@/components/ui/button";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Skeleton } from "@/components/ui/skeleton";
import { EmptyState, InlineError } from "@/components/empty-state";
import { deleteJob, planJob, runJob, type Job, type Plan } from "@/lib/api";
import { formatBytes } from "@/lib/format";
import { queryKeys } from "@/lib/query-keys";
import { NewJobSheet } from "@/components/jobs/new-job-sheet";
import { FileDiff } from "lucide-react";

export function JobRowActions({ job }: { job: Job }) {
  const router = useRouter();
  const queryClient = useQueryClient();
  const [planOpen, setPlanOpen] = useState(false);
  const [plan, setPlan] = useState<Plan | null>(null);

  const planMutation = useMutation({
    mutationFn: () => planJob(job.id),
    // Open the dialog as soon as the request goes out, not only on success:
    // planning can take a while (it enumerates both sides), and a failed plan
    // used to produce nothing but a toast that scrolled away. Now the dialog
    // itself shows pending → result-or-error.
    onMutate: () => {
      setPlan(null);
      setPlanOpen(true);
    },
    onSuccess: (data) => {
      setPlan(data);
    },
    onError: (error) => {
      toast.error(error instanceof Error ? error.message : "Failed to plan job");
    },
  });

  const runMutation = useMutation({
    mutationFn: () => runJob(job.id, { detach: true }),
    onSuccess: (data) => {
      toast.success("Run started");
      queryClient.invalidateQueries({ queryKey: queryKeys.jobs });
      router.push(`/runs/${data.run_id}`);
    },
    onError: (error) => {
      toast.error(error instanceof Error ? error.message : "Failed to start run");
    },
  });

  const deleteMutation = useMutation({
    mutationFn: () => deleteJob(job.id),
    onSuccess: () => {
      toast.success(`Job "${job.name}" deleted`);
      queryClient.invalidateQueries({ queryKey: queryKeys.jobs });
    },
    onError: (error) => {
      toast.error(error instanceof Error ? error.message : "Failed to delete job");
    },
  });

  const [editOpen, setEditOpen] = useState(false);

  return (
    <div className="flex items-center justify-end gap-2">
      <Button variant="outline" size="sm" onClick={() => setEditOpen(true)}>
        Edit
      </Button>

      <NewJobSheet
        open={editOpen}
        onOpenChange={setEditOpen}
        jobId={job.id}
        initialSpec={job.spec}
        hideTrigger
      />

      <Button variant="outline" size="sm" onClick={() => planMutation.mutate()} disabled={planMutation.isPending}>
        {planMutation.isPending ? "Planning…" : "Plan"}
      </Button>

      <Button size="sm" onClick={() => runMutation.mutate()} disabled={runMutation.isPending}>
        {runMutation.isPending ? "Starting…" : "Run"}
      </Button>

      <AlertDialog>
        <AlertDialogTrigger className={buttonVariants({ variant: "destructive", size: "sm" })}>
          Delete
        </AlertDialogTrigger>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Delete &quot;{job.name}&quot;?</AlertDialogTitle>
            <AlertDialogDescription>
              {/* Verified against the live daemon rather than left as an open
                  question in user-facing copy: DELETE /jobs/{id} cascades, and
                  a subsequent GET of one of its runs 404s. */}
              This deletes the job definition <span className="font-semibold text-foreground">and its entire run
              history</span> — every past plan, transfer, and verification record for this job goes with it. Not
              reversible.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Cancel</AlertDialogCancel>
            <AlertDialogAction
              className={buttonVariants({ variant: "destructive" })}
              onClick={() => deleteMutation.mutate()}
            >
              Delete
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      <Dialog open={planOpen} onOpenChange={setPlanOpen}>
        <DialogContent className="sm:max-w-2xl">
          <DialogHeader>
            <DialogTitle>Plan for &quot;{job.name}&quot;</DialogTitle>
          </DialogHeader>
          {/* A plan that fails is the most informative failure in the app
              (bad URI, missing credential, unreachable host) — the toast
              alone loses it, so the dialog says it too. */}
          {planMutation.isPending && (
            <div className="grid gap-3">
              <Skeleton className="h-5 w-64" />
              <div className="flex flex-wrap gap-2">
                {[0, 1, 2, 3, 4].map((i) => (
                  <Skeleton key={i} className="h-5 w-20" />
                ))}
              </div>
              <Skeleton className="h-40 w-full" />
            </div>
          )}
          {planMutation.isError && (
            <InlineError
              title="Planning failed"
              error={planMutation.error}
              detail="No bytes were moved — planning is a read-only diff of source against destination."
            />
          )}
          {!planMutation.isPending && plan && (
            <div className="grid gap-4">
              <div className="flex flex-wrap items-center gap-2 text-sm">
                <Badge variant="secondary" className="font-mono text-xs">{plan.transport}</Badge>
                <span className="text-muted-foreground">{plan.reason}</span>
              </div>
              <div className="flex flex-wrap gap-2">
                <Badge variant="outline" className="font-mono text-xs">create {plan.counts.create}</Badge>
                <Badge variant="outline" className="font-mono text-xs">update {plan.counts.update}</Badge>
                <Badge variant="outline" className="font-mono text-xs">delete {plan.counts.delete}</Badge>
                <Badge variant="outline" className="font-mono text-xs">skip {plan.counts.skip}</Badge>
                <Badge variant="outline" className="font-mono text-xs">{formatBytes(plan.total_bytes)} total</Badge>
              </div>
              <div className="max-h-72 overflow-auto rounded-md border">
                <Table>
                  <TableHeader>
                    <TableRow>
                      <TableHead>Key</TableHead>
                      <TableHead>Action</TableHead>
                      <TableHead className="text-right">Size</TableHead>
                    </TableRow>
                  </TableHeader>
                  <TableBody>
                    {plan.items.length === 0 ? (
                      <TableRow className="hover:bg-transparent">
                        <TableCell colSpan={3}>
                          <EmptyState
                            icon={FileDiff}
                            title="Nothing to transfer"
                            description="Source and destination already agree under this job's mode and filters, so the plan is empty. Running it would move no bytes."
                          />
                        </TableCell>
                      </TableRow>
                    ) : (
                      plan.items.map((item, i) => (
                        <TableRow key={`${item.key}-${i}`}>
                          <TableCell className="font-mono text-xs">{item.key}</TableCell>
                          <TableCell className="font-mono text-xs">{item.action}</TableCell>
                          <TableCell className="text-right font-mono text-xs">{formatBytes(item.size)}</TableCell>
                        </TableRow>
                      ))
                    )}
                  </TableBody>
                </Table>
              </div>
            </div>
          )}
          <DialogFooter>
            <Button
              variant="outline"
              onClick={() => plan && router.push(`/runs/${plan.run_id}`)}
              disabled={!plan}
            >
              View run
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
