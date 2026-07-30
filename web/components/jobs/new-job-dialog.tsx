"use client";

import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Button, buttonVariants } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  createDefaultJobSpec,
  createJob,
  type JobSpec,
  type SyncMode,
  type VerifyMode,
} from "@/lib/api";
import { queryKeys } from "@/lib/query-keys";

// Phase 1 scope note: "continuous" sync mode exists in the JobSpec contract
// but no Phase 1 transport implements it yet (see docs/DEFERRED.md upstream),
// so it's intentionally left off this form to avoid offering a mode that
// would just fail.
const MODE_OPTIONS: { value: SyncMode; label: string }[] = [
  { value: "oneshot", label: "One-shot — transfer once, skip identical dest items" },
  { value: "mirror", label: "Mirror — one-shot, plus delete dest items absent from source" },
  { value: "incremental", label: "Incremental — one-shot, diffed by checksum" },
];

const VERIFY_OPTIONS: { value: VerifyMode; label: string }[] = [
  { value: "none", label: "None" },
  { value: "size", label: "Size only" },
  { value: "quick", label: "Quick (size + mtime)" },
  { value: "checksum", label: "Checksum (BLAKE3 Merkle)" },
  { value: "deep", label: "Deep (+ perms/xattr/ACL)" },
];

export function NewJobDialog() {
  const [open, setOpen] = useState(false);
  const [spec, setSpec] = useState<JobSpec>(createDefaultJobSpec);
  const queryClient = useQueryClient();

  const mutation = useMutation({
    mutationFn: (body: JobSpec) => createJob(body),
    onSuccess: (created) => {
      toast.success(`Job "${created.name}" created`);
      queryClient.invalidateQueries({ queryKey: queryKeys.jobs });
      setOpen(false);
      setSpec(createDefaultJobSpec());
    },
    onError: (error) => {
      toast.error(error instanceof Error ? error.message : "Failed to create job");
    },
  });

  const canSubmit =
    spec.name.trim().length > 0 &&
    spec.source.uri.trim().length > 0 &&
    spec.dest.uri.trim().length > 0 &&
    !mutation.isPending;

  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (!next) setSpec(createDefaultJobSpec());
      }}
    >
      <DialogTrigger className={buttonVariants({ size: "sm" })}>New Job</DialogTrigger>
      <DialogContent className="sm:max-w-lg">
        <DialogHeader>
          <DialogTitle>New migration job</DialogTitle>
          <DialogDescription>
            Minimal Phase 1 form: name, source/dest URI, mode, verify. Concurrency,
            retries, bandwidth limit, and filters use sensible defaults — this stub
            doesn&apos;t expose every JobSpec field yet.
          </DialogDescription>
        </DialogHeader>

        <form
          className="grid gap-4"
          onSubmit={(e) => {
            e.preventDefault();
            if (canSubmit) mutation.mutate(spec);
          }}
        >
          <div className="grid gap-1.5">
            <Label htmlFor="job-name">Name</Label>
            <Input
              id="job-name"
              placeholder="photos-to-minio"
              value={spec.name}
              onChange={(e) => setSpec((s) => ({ ...s, name: e.target.value }))}
              required
            />
          </div>

          <div className="grid gap-1.5">
            <Label htmlFor="job-source">Source URI</Label>
            <Input
              id="job-source"
              placeholder="file:///path"
              value={spec.source.uri}
              onChange={(e) => setSpec((s) => ({ ...s, source: { ...s.source, uri: e.target.value } }))}
              required
            />
          </div>

          <div className="grid gap-1.5">
            <Label htmlFor="job-dest">Destination URI</Label>
            <Input
              id="job-dest"
              placeholder="s3://bucket/prefix?endpoint=..."
              value={spec.dest.uri}
              onChange={(e) => setSpec((s) => ({ ...s, dest: { ...s.dest, uri: e.target.value } }))}
              required
            />
          </div>

          <div className="grid grid-cols-2 gap-4">
            <div className="grid gap-1.5">
              <Label htmlFor="job-mode">Mode</Label>
              <Select
                value={spec.mode}
                onValueChange={(value) => setSpec((s) => ({ ...s, mode: value as SyncMode }))}
              >
                <SelectTrigger id="job-mode" className="w-full">
                  <SelectValue placeholder="Mode" />
                </SelectTrigger>
                <SelectContent>
                  {MODE_OPTIONS.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>

            <div className="grid gap-1.5">
              <Label htmlFor="job-verify">Verify</Label>
              <Select
                value={spec.verify.mode}
                onValueChange={(value) =>
                  setSpec((s) => ({ ...s, verify: { ...s.verify, mode: value as VerifyMode } }))
                }
              >
                <SelectTrigger id="job-verify" className="w-full">
                  <SelectValue placeholder="Verify mode" />
                </SelectTrigger>
                <SelectContent>
                  {VERIFY_OPTIONS.map((opt) => (
                    <SelectItem key={opt.value} value={opt.value}>
                      {opt.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
          </div>

          <div className="grid gap-1.5">
            <Label htmlFor="job-transport">Transport</Label>
            <Input
              id="job-transport"
              placeholder="auto"
              value={spec.transport}
              onChange={(e) => setSpec((s) => ({ ...s, transport: e.target.value }))}
            />
          </div>

          <DialogFooter>
            <Button type="submit" disabled={!canSubmit}>
              {mutation.isPending ? "Creating…" : "Create job"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
