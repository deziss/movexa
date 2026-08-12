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
import { deleteJob, planJob, runJob, type Job, type Plan } from "@/lib/api";
import { formatBytes } from "@/lib/format";
import { queryKeys } from "@/lib/query-keys";
import { NewJobSheet } from "@/components/jobs/new-job-sheet";

export function JobRowActions({ job }: { job: Job }) {
  const router = useRouter();
  const queryClient = useQueryClient();
  const [planOpen, setPlanOpen] = useState(false);
  const [plan, setPlan] = useState<Plan | null>(null);

  const planMutation = useMutation({
    mutationFn: () => planJob(job.id),
    onSuccess: (data) => {
      setPlan(data);
      setPlanOpen(true);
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
              This removes the job definition via <code>DELETE /jobs/{"{id}"}</code>. Whether past
              runs are cascade-deleted or kept is up to the API — check the live backend&apos;s
              behavior once available.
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
          {plan && (
            <div className="grid gap-4">
              <div className="flex flex-wrap items-center gap-2 text-sm">
                <Badge variant="secondary">{plan.transport}</Badge>
                <span className="text-muted-foreground">{plan.reason}</span>
              </div>
              <div className="flex flex-wrap gap-2">
                <Badge variant="outline">create {plan.counts.create}</Badge>
                <Badge variant="outline">update {plan.counts.update}</Badge>
                <Badge variant="outline">delete {plan.counts.delete}</Badge>
                <Badge variant="outline">skip {plan.counts.skip}</Badge>
                <Badge variant="outline">{formatBytes(plan.total_bytes)} total</Badge>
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
                      <TableRow>
                        <TableCell colSpan={3} className="text-center text-muted-foreground">
                          No items.
                        </TableCell>
                      </TableRow>
                    ) : (
                      plan.items.map((item, i) => (
                        <TableRow key={`${item.key}-${i}`}>
                          <TableCell className="font-mono text-xs">{item.key}</TableCell>
                          <TableCell>{item.action}</TableCell>
                          <TableCell className="text-right">{formatBytes(item.size)}</TableCell>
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
