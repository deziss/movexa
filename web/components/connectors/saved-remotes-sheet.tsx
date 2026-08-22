"use client";

import { useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";
import { HardDrive, Server, Shield } from "lucide-react";

import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
  SheetTrigger,
} from "@/components/ui/sheet";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { InlineError } from "@/components/empty-state";
import { createConnectorConfig } from "@/lib/api";

const SCHEME_OPTIONS = [
  { value: "s3", label: "Amazon S3 / MinIO / S3 Compatible" },
  { value: "sftp", label: "SFTP / SSH Server" },
  { value: "file", label: "Local Filesystem / Mount" },
  { value: "azureblob", label: "Azure Blob Storage" },
  { value: "gcs", label: "Google Cloud Storage" },
  { value: "drive", label: "Google Drive" },
  { value: "onedrive", label: "Microsoft OneDrive" },
  { value: "dropbox", label: "Dropbox" },
  { value: "postgres", label: "PostgreSQL Database" },
  { value: "mysql", label: "MySQL Database" },
];

export function SavedRemotesSheet({
  open: openProp,
  onOpenChange: onOpenChangeProp,
  onSuccessCreated,
  hideTrigger,
}: {
  open?: boolean;
  onOpenChange?: (open: boolean) => void;
  onSuccessCreated?: (configName: string) => void;
  hideTrigger?: boolean;
}) {
  const [openState, setOpenState] = useState(false);
  const open = openProp ?? openState;

  const [name, setName] = useState("");
  const [scheme, setScheme] = useState("s3");
  const [endpoint, setEndpoint] = useState("");
  const [bucketOrPath, setBucketOrPath] = useState("");
  const [region, setRegion] = useState("us-east-1");
  const [accessKey, setAccessKey] = useState("");
  const [secretRef, setSecretRef] = useState("");

  const queryClient = useQueryClient();

  function closeSheet() {
    setOpenState(false);
    onOpenChangeProp?.(false);
  }

  const mutation = useMutation({
    mutationFn: () => {
      const configObj: Record<string, string> = {};
      if (endpoint.trim()) configObj.endpoint = endpoint.trim();
      if (bucketOrPath.trim()) configObj.path = bucketOrPath.trim();
      if (region.trim()) configObj.region = region.trim();
      if (accessKey.trim()) configObj.access_key = accessKey.trim();

      return createConnectorConfig({
        name: name.trim(),
        scheme,
        config: configObj,
        secret_ref: secretRef.trim() || undefined,
      });
    },
    onSuccess: (res) => {
      toast.success(`Saved remote "${res.name}" created`);
      queryClient.invalidateQueries({ queryKey: ["connector-configs"] });
      onSuccessCreated?.(res.name);
      closeSheet();
    },
    onError: (err) => {
      toast.error(err instanceof Error ? err.message : "Failed to save remote config");
    },
  });

  const canSubmit = name.trim().length > 0 && scheme.length > 0 && !mutation.isPending;

  return (
    <Sheet
      open={open}
      onOpenChange={(next) => {
        setOpenState(next);
        onOpenChangeProp?.(next);
      }}
    >
      {/* This was a bare <Button> with no onClick and no SheetTrigger around
          it — a dead control on three separate pages (dashboard, connectors,
          saved remotes), including inside the "no saved remotes yet" empty
          state whose entire job is to open this sheet. */}
      {!hideTrigger && (
        <SheetTrigger
          render={<Button variant="outline" size="sm" className="gap-1.5 text-xs" />}
        >
          <Server className="size-3.5" /> Save Remote / Server
        </SheetTrigger>
      )}
      {/* `w-full` alone loses to the primitive's own `data-[side=right]:w-3/4`
          on specificity, so the mobile sheet was 75% wide; matching the
          variant is what actually makes it full-bleed on a phone. */}
      <SheetContent className="gap-0 overflow-y-auto data-[side=right]:w-full data-[side=right]:sm:max-w-xl">
        <SheetHeader>
          <SheetTitle className="flex items-center gap-2">
            <HardDrive className="size-5 text-primary" /> Save Remote / Server Connection
          </SheetTitle>
          <SheetDescription>
            Save reusable cloud, server, or database credentials and endpoints to easily select when creating migration jobs.
          </SheetDescription>
        </SheetHeader>

        <form
          className="flex flex-1 flex-col gap-4 px-4 py-4"
          onSubmit={(e) => {
            e.preventDefault();
            if (canSubmit) mutation.mutate();
          }}
        >
          {/* The toast is gone in four seconds; a form that silently refuses
              to save is worse than one that says why. */}
          {mutation.isError && (
            <InlineError
              title="Could not save this remote"
              error={mutation.error}
              detail="Nothing was written — fix the field it names and submit again."
            />
          )}

          <div className="grid gap-1.5">
            <Label htmlFor="remote-name">Connection Name</Label>
            <Input
              id="remote-name"
              className="font-mono text-sm"
              placeholder="e.g. prod-minio, nas-sftp, local-backup"
              value={name}
              onChange={(e) => setName(e.target.value)}
              required
            />
          </div>

          <div className="grid gap-1.5">
            <Label htmlFor="remote-scheme">Provider / Protocol</Label>
            <Select value={scheme} onValueChange={(val) => val && setScheme(val)}>
              <SelectTrigger id="remote-scheme" className="w-full">
                <SelectValue placeholder="Select scheme" />
              </SelectTrigger>
              <SelectContent>
                {SCHEME_OPTIONS.map((opt) => (
                  <SelectItem key={opt.value} value={opt.value}>
                    {opt.label}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          {scheme === "s3" && (
            <>
              <div className="grid gap-1.5">
                <Label htmlFor="remote-endpoint">Endpoint URL (Optional for AWS S3)</Label>
                <Input
                  id="remote-endpoint"
                  className="font-mono text-sm"
                  placeholder="http://minio:9000"
                  value={endpoint}
                  onChange={(e) => setEndpoint(e.target.value)}
                />
              </div>
              <div className="grid grid-cols-2 gap-3">
                <div className="grid gap-1.5">
                  <Label htmlFor="remote-bucket">Bucket / Prefix</Label>
                  <Input
                    id="remote-bucket"
                    className="font-mono text-sm"
                    placeholder="my-bucket/folder"
                    value={bucketOrPath}
                    onChange={(e) => setBucketOrPath(e.target.value)}
                  />
                </div>
                <div className="grid gap-1.5">
                  <Label htmlFor="remote-region">Region</Label>
                  <Input
                    id="remote-region"
                    className="font-mono text-sm"
                    placeholder="us-east-1"
                    value={region}
                    onChange={(e) => setRegion(e.target.value)}
                  />
                </div>
              </div>
              <div className="grid gap-1.5">
                <Label htmlFor="remote-access-key">Access Key ID</Label>
                <Input
                  id="remote-access-key"
                  className="font-mono text-sm"
                  placeholder="AKIAIOSFODNN7EXAMPLE"
                  value={accessKey}
                  onChange={(e) => setAccessKey(e.target.value)}
                />
              </div>
            </>
          )}

          {scheme === "sftp" && (
            <>
              <div className="grid gap-1.5">
                <Label htmlFor="remote-sftp-host">SFTP Host:Port</Label>
                <Input
                  id="remote-sftp-host"
                  className="font-mono text-sm"
                  placeholder="sftp.example.com:22"
                  value={endpoint}
                  onChange={(e) => setEndpoint(e.target.value)}
                />
              </div>
              <div className="grid gap-1.5">
                <Label htmlFor="remote-sftp-path">Remote Path</Label>
                <Input
                  id="remote-sftp-path"
                  className="font-mono text-sm"
                  placeholder="/var/backups"
                  value={bucketOrPath}
                  onChange={(e) => setBucketOrPath(e.target.value)}
                />
              </div>
            </>
          )}

          {scheme === "file" && (
            <div className="grid gap-1.5">
              <Label htmlFor="remote-file-path">Base Path</Label>
              <Input
                id="remote-file-path"
                className="font-mono text-sm"
                placeholder="/mnt/storage/media"
                value={bucketOrPath}
                onChange={(e) => setBucketOrPath(e.target.value)}
              />
            </div>
          )}

          <div className="grid gap-1.5 border-t pt-3">
            <Label htmlFor="remote-secret-ref" className="flex items-center gap-1.5 text-xs font-semibold">
              <Shield className="size-3.5 text-amber-500" /> Secret / Key Ref
            </Label>
            <Input
              id="remote-secret-ref"
              placeholder="e.g. env:MY_MINIO_SECRET or plain secret text"
              value={secretRef}
              onChange={(e) => setSecretRef(e.target.value)}
              className="font-mono text-xs"
            />
            <p className="text-[11px] text-muted-foreground">
              Store credentials as a reference — <span className="font-mono">env:VAR_NAME</span> or{" "}
              <span className="font-mono">vault:path#key</span> — so the literal secret never lands in a job spec.
            </p>
          </div>

          <SheetFooter className="mt-4 border-t pt-3">
            <Button type="submit" disabled={!canSubmit}>
              {mutation.isPending ? "Saving…" : "Save Remote"}
            </Button>
          </SheetFooter>
        </form>
      </SheetContent>
    </Sheet>
  );
}
