"use client";

import { useEffect, useState, type DragEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { toast } from "sonner";
import { ArrowRight, Database, FolderInput, HardDrive, Settings2, Sparkles } from "lucide-react";

import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
  SheetTrigger,
} from "@/components/ui/sheet";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Button, buttonVariants } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Checkbox } from "@/components/ui/checkbox";
import { Switch } from "@/components/ui/switch";
import { Card } from "@/components/ui/card";
import { cn } from "@/lib/utils";
import { useAdvancedMode } from "@/lib/advanced-mode";
import { InlineError } from "@/components/empty-state";
import { SortableGlobList } from "@/components/jobs/sortable-glob-list";
import {
  createDefaultJobSpec,
  createJob,
  generateRandomJobName,
  listConnectorConfigs,
  updateJob,
  type ConnectorConfig,
  type JobSpec,
  type SyncMode,
  type VerifyMode,
} from "@/lib/api";
import { SavedRemotesSheet } from "@/components/connectors/saved-remotes-sheet";
import { useQuery } from "@tanstack/react-query";
import { queryKeys } from "@/lib/query-keys";

// "continuous" sync mode exists in the JobSpec contract but no Phase 1
// transport implements it yet (see docs/DEFERRED.md upstream) — deliberately
// left off this form so it never offers a mode that would just fail.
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

// Only "none" — the transfer path compresses nothing, and the API rejects
// gzip/zstd/auto rather than silently ignoring them (internal/spec
// unwiredOptions). Offering the others here would only produce a 400.
const COMPRESSION_OPTIONS = [{ value: "none", label: "None (compression is not implemented)" }];

const SCHEDULE_PRESETS: { value: string; label: string; cron: string }[] = [
  { value: "manual", label: "Manual (no schedule)", cron: "" },
  { value: "hourly", label: "Hourly", cron: "0 * * * *" },
  { value: "daily", label: "Daily at 03:00", cron: "0 3 * * *" },
  { value: "weekly", label: "Weekly (Sun 03:00)", cron: "0 3 * * 0" },
  { value: "custom", label: "Custom cron…", cron: "" },
];

function schemeIcon(uri: string) {
  if (uri.startsWith("s3://")) return Database;
  if (uri.startsWith("sftp://")) return HardDrive;
  return FolderInput;
}

/** Reads a dropped folder/file's name via the HTML5 DataTransferItem API.
 * Browsers deliberately never expose a dropped item's absolute filesystem
 * path (a real sandboxing limit, not a bug here) — this can only offer the
 * item's own name as a starting point for the user to complete into a real
 * `file://` path. */
function droppedEntryName(e: DragEvent<HTMLElement>): string | null {
  const item = e.dataTransfer?.items?.[0];
  if (!item) return null;
  const entry = "webkitGetAsEntry" in item ? item.webkitGetAsEntry() : null;
  return entry?.name ?? item.getAsFile()?.name ?? null;
}

export function NewJobSheet({
  prefill,
  initialSpec,
  jobId,
  open: openProp,
  onOpenChange: onOpenChangeProp,
  hideTrigger,
}: {
  prefill?: Partial<Pick<JobSpec, "source" | "dest">>;
  initialSpec?: JobSpec;
  jobId?: string;
  /** Controlled open state — e.g. EndpointBrowser opens this programmatically
   * after a drag-drop, with no visible trigger of its own (see hideTrigger). */
  open?: boolean;
  onOpenChange?: (open: boolean) => void;
  hideTrigger?: boolean;
}) {
  const [openState, setOpenState] = useState(false);
  const open = openProp ?? openState;
  const isEditing = Boolean(jobId);
  const [spec, setSpec] = useState<JobSpec>(() => initialSpec ?? { ...createDefaultJobSpec(), ...prefill });
  const [tab, setTab] = useState("basics");
  const { advanced: globalAdvanced } = useAdvancedMode();
  // Per-form override, defaulting to the global preference each time the
  // sheet opens fresh — see lib/advanced-mode.tsx's doc comment.
  const [formAdvanced, setFormAdvanced] = useState(globalAdvanced);
  const [dragOverSource, setDragOverSource] = useState(false);
  // Bumped on every open so SortableGlobList remounts with fresh identity
  // instead of dragging along a prior job's row ids/state.
  const [resetKey, setResetKey] = useState(0);
  const queryClient = useQueryClient();

  useEffect(() => {
    if (open) {
      setSpec(initialSpec ?? { ...createDefaultJobSpec(), ...prefill });
      setFormAdvanced(globalAdvanced);
      setResetKey((k) => k + 1);
    }
  }, [open, initialSpec, globalAdvanced]);

  const { data: savedRemotes } = useQuery({
    queryKey: ["connector-configs"],
    queryFn: () => listConnectorConfigs(),
  });

  function constructUri(cfg: ConnectorConfig): string {
    const c = cfg.config || {};
    if (cfg.scheme === "s3") {
      const path = c.path || "bucket";
      const params = new URLSearchParams();
      if (c.endpoint) params.set("endpoint", c.endpoint);
      if (c.region) params.set("region", c.region);
      if (c.access_key) params.set("access_key", c.access_key);
      const qs = params.toString();
      return `s3://${path}${qs ? `?${qs}` : ""}`;
    }
    if (cfg.scheme === "sftp") {
      const host = c.endpoint || "host";
      const path = c.path ? (c.path.startsWith("/") ? c.path : `/${c.path}`) : "/";
      return `sftp://${host}${path}`;
    }
    if (cfg.scheme === "file") {
      const path = c.path || "/";
      return `file://${path.startsWith("/") ? path : `/${path}`}`;
    }
    return `${cfg.scheme}://${c.endpoint || c.path || "target"}`;
  }

  function closeSheet() {
    setOpenState(false);
    onOpenChangeProp?.(false);
  }

  const mutation = useMutation({
    mutationFn: (body: JobSpec) => (jobId ? updateJob(jobId, body) : createJob(body)),
    onSuccess: (saved, submitted) => {
      // POST /jobs answers with `{"id": "..."}` and nothing else (PUT does
      // return the full job), so reading `saved.name` on create produced a
      // literal `Job "undefined" created`. The name we just submitted is the
      // authoritative one either way.
      const name = saved?.name ?? submitted.name;
      toast.success(jobId ? `Job "${name}" updated` : `Job "${name}" created`);
      queryClient.invalidateQueries({ queryKey: queryKeys.jobs });
      closeSheet();
    },
    onError: (error) => {
      toast.error(error instanceof Error ? error.message : jobId ? "Failed to update job" : "Failed to create job");
    },
  });

  function resetForm() {
    setSpec({ ...createDefaultJobSpec(), ...prefill });
    setTab("basics");
  }

  const canSubmit =
    spec.name.trim().length > 0 &&
    spec.source.uri.trim().length > 0 &&
    spec.dest.uri.trim().length > 0 &&
    !mutation.isPending;

  const SourceIcon = schemeIcon(spec.source.uri);
  const DestIcon = schemeIcon(spec.dest.uri);
  const schedulePreset =
    SCHEDULE_PRESETS.find((p) => p.cron === spec.schedule && p.value !== "custom")?.value ??
    (spec.schedule ? "custom" : "manual");

  return (
    <Sheet
      open={open}
      onOpenChange={(next) => {
        setOpenState(next);
        onOpenChangeProp?.(next);
        if (next) {
          setSpec(initialSpec ?? { ...createDefaultJobSpec(), ...prefill });
          setFormAdvanced(globalAdvanced);
          setResetKey((k) => k + 1);
        } else {
          resetForm();
        }
      }}
    >
      {!hideTrigger && <SheetTrigger className={buttonVariants({ size: "sm" })}>New Job</SheetTrigger>}
      {/* `w-full` alone loses to the primitive's own `data-[side=right]:w-3/4`
          on specificity, so the wizard was squeezed into 75% of a phone
          screen; matching the variant is what actually makes it full-bleed. */}
      <SheetContent className="gap-0 overflow-y-auto data-[side=right]:w-full data-[side=right]:sm:max-w-2xl">
        <SheetHeader>
          <SheetTitle>{isEditing ? "Edit migration job" : "New migration job"}</SheetTitle>
          <SheetDescription>
            Movexa plans a diff, picks a transport, transfers, then verifies.
          </SheetDescription>
        </SheetHeader>

        {/* 3-card visual composer — click a card to jump to its tab. */}
        <div className="flex flex-col gap-2 px-4 py-3 sm:flex-row sm:items-center">
          <button
            type="button"
            onClick={() => setTab("basics")}
            className="min-w-0 flex-1 text-left"
          >
            <Card className="gap-1 p-3 transition-colors hover:border-primary/50">
              <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
                <SourceIcon className="size-3.5" /> Source
              </div>
              <div className="truncate font-mono text-xs font-medium">{spec.source.uri || "not set"}</div>
            </Card>
          </button>
          <ArrowRight className="size-4 shrink-0 self-center rotate-90 text-muted-foreground sm:rotate-0" />
          <button
            type="button"
            onClick={() => setTab(formAdvanced ? "performance" : "basics")}
            className="min-w-0 flex-1 text-left"
          >
            <Card className="gap-1 p-3 transition-colors hover:border-primary/50">
              <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
                <Settings2 className="size-3.5" /> {spec.mode}
              </div>
              <div className="truncate text-sm font-medium">
                <span className="font-mono text-xs">{spec.transport || "auto"}</span> transport
              </div>
            </Card>
          </button>
          <ArrowRight className="size-4 shrink-0 self-center rotate-90 text-muted-foreground sm:rotate-0" />
          <button
            type="button"
            onClick={() => setTab("basics")}
            className="min-w-0 flex-1 text-left"
          >
            <Card className="gap-1 p-3 transition-colors hover:border-primary/50">
              <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
                <DestIcon className="size-3.5" /> Destination
              </div>
              <div className="truncate font-mono text-xs font-medium">{spec.dest.uri || "not set"}</div>
            </Card>
          </button>
        </div>

        <div className="flex items-center justify-between gap-2 border-y px-4 py-2">
          <Label htmlFor="form-advanced" className="text-xs text-muted-foreground">
            Advanced fields (transport tuning, verify, filters, schedule)
          </Label>
          <Switch id="form-advanced" checked={formAdvanced} onCheckedChange={setFormAdvanced} />
        </div>

        <form
          className="flex flex-1 flex-col overflow-hidden"
          onSubmit={(e) => {
            e.preventDefault();
            if (!canSubmit) return;
            const normalizeUri = (uri: string) => {
              const u = uri.trim();
              if (!u.includes("://") && (u.startsWith("/") || u.startsWith("./") || u.startsWith("~"))) {
                return `file://${u.startsWith("/") ? u : `/${u}`}`;
              }
              if (u.startsWith("file://") && !u.startsWith("file:///")) {
                return u.replace("file://", "file:///");
              }
              return u;
            };
            const payload: JobSpec = {
              ...spec,
              source: { ...spec.source, uri: normalizeUri(spec.source.uri) },
              dest: { ...spec.dest, uri: normalizeUri(spec.dest.uri) },
            };
            mutation.mutate(payload);
          }}
        >
          <Tabs value={tab} onValueChange={setTab} className="flex-1 overflow-hidden px-4 py-3">
            <TabsList className={cn("w-full overflow-x-auto", !formAdvanced && "hidden")}>
              <TabsTrigger value="basics">Basics</TabsTrigger>
              <TabsTrigger value="performance">Transport</TabsTrigger>
              <TabsTrigger value="verify">Verify</TabsTrigger>
              <TabsTrigger value="filters">Filters</TabsTrigger>
              <TabsTrigger value="schedule">Schedule</TabsTrigger>
            </TabsList>

            <TabsContent value="basics" className="grid gap-4 py-3">
              <div className="grid gap-1.5">
                <div className="flex items-center justify-between">
                  <Label htmlFor="job-name">Name</Label>
                  {!isEditing && (
                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      className="h-6 text-xs text-muted-foreground hover:text-foreground"
                      onClick={() => setSpec((s) => ({ ...s, name: generateRandomJobName() }))}
                    >
                      <Sparkles className="mr-1 size-3 text-amber-500" /> Randomize
                    </Button>
                  )}
                </div>
                <Input
                  id="job-name"
                  className="font-mono text-sm"
                  placeholder="photos-to-minio"
                  value={spec.name}
                  onChange={(e) => setSpec((s) => ({ ...s, name: e.target.value }))}
                  required
                />
              </div>

              <div
                className={cn(
                  "grid gap-1.5 rounded-md p-1.5 transition-colors",
                  dragOverSource && "bg-accent ring-2 ring-primary/40",
                )}
                onDragOver={(e) => {
                  e.preventDefault();
                  setDragOverSource(true);
                }}
                onDragLeave={() => setDragOverSource(false)}
                onDrop={(e) => {
                  e.preventDefault();
                  setDragOverSource(false);
                  const name = droppedEntryName(e);
                  if (!name) return;
                  if (!spec.source.uri.trim()) {
                    setSpec((s) => ({ ...s, source: { ...s.source, uri: `file:///${name}` } }));
                  }
                  toast.info(
                    `Dropped "${name}" — browsers can't reveal a dropped item's full server path. Edit the source URI above to point at its real absolute location.`,
                  );
                }}
              >
                <div className="flex items-center justify-between gap-2">
                  <Label htmlFor="job-source">
                    Source URI <span className="text-muted-foreground">(drop a file/folder here)</span>
                  </Label>
                  {savedRemotes && savedRemotes.length > 0 && (
                    <Select
                      onValueChange={(name) => {
                        const found = savedRemotes.find((r) => r.name === name);
                        if (found) {
                          const uri = constructUri(found);
                          setSpec((s) => ({
                            ...s,
                            source: { ...s.source, uri, secret: found.secret_ref || s.source.secret },
                          }));
                        }
                      }}
                    >
                      <SelectTrigger className="h-7 w-48 text-xs">
                        <SelectValue placeholder="Use saved remote…" />
                      </SelectTrigger>
                      <SelectContent>
                        {savedRemotes.map((r) => (
                          <SelectItem key={`src-${r.name}`} value={r.name} className="text-xs">
                            {r.name} ({r.scheme})
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  )}
                </div>
                <Input
                  id="job-source"
                  className="font-mono text-sm"
                  placeholder="file:///path or s3://bucket"
                  value={spec.source.uri}
                  onChange={(e) => setSpec((s) => ({ ...s, source: { ...s.source, uri: e.target.value } }))}
                  required
                />
                <Input
                  aria-label="Source secret reference"
                  placeholder="Secret ref (optional), e.g. env:SOURCE_SECRET"
                  value={spec.source.secret ?? ""}
                  onChange={(e) => setSpec((s) => ({ ...s, source: { ...s.source, secret: e.target.value } }))}
                  className="font-mono text-xs"
                />
              </div>

              <div className="grid gap-1.5">
                <div className="flex items-center justify-between gap-2">
                  <Label htmlFor="job-dest">Destination URI</Label>
                  {savedRemotes && savedRemotes.length > 0 && (
                    <Select
                      onValueChange={(name) => {
                        const found = savedRemotes.find((r) => r.name === name);
                        if (found) {
                          const uri = constructUri(found);
                          setSpec((s) => ({
                            ...s,
                            dest: { ...s.dest, uri, secret: found.secret_ref || s.dest.secret },
                          }));
                        }
                      }}
                    >
                      <SelectTrigger className="h-7 w-48 text-xs">
                        <SelectValue placeholder="Use saved remote…" />
                      </SelectTrigger>
                      <SelectContent>
                        {savedRemotes.map((r) => (
                          <SelectItem key={`dst-${r.name}`} value={r.name} className="text-xs">
                            {r.name} ({r.scheme})
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  )}
                </div>
                <Input
                  id="job-dest"
                  className="font-mono text-sm"
                  placeholder="s3://bucket/prefix?endpoint=..."
                  value={spec.dest.uri}
                  onChange={(e) => setSpec((s) => ({ ...s, dest: { ...s.dest, uri: e.target.value } }))}
                  required
                />
                <Input
                  aria-label="Destination secret reference"
                  placeholder="Secret ref (optional), e.g. env:DEST_SECRET"
                  value={spec.dest.secret ?? ""}
                  onChange={(e) => setSpec((s) => ({ ...s, dest: { ...s.dest, secret: e.target.value } }))}
                  className="font-mono text-xs"
                />
              </div>

              <div className="grid gap-1.5">
                <Label htmlFor="job-mode">Mode</Label>
                <Select value={spec.mode} onValueChange={(value) => setSpec((s) => ({ ...s, mode: value as SyncMode }))}>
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
            </TabsContent>

            <TabsContent value="performance" className="grid gap-4 py-3">
              <div className="grid gap-1.5">
                <Label htmlFor="job-transport">Transport override</Label>
                <Input
                  id="job-transport"
                  className="font-mono text-sm"
                  placeholder="auto"
                  value={spec.transport}
                  onChange={(e) => setSpec((s) => ({ ...s, transport: e.target.value }))}
                />
              </div>
              <div className="grid grid-cols-2 gap-4">
                <div className="grid gap-1.5">
                  <Label htmlFor="job-concurrency">Concurrency</Label>
                  <Input
                    id="job-concurrency"
                    className="font-mono text-sm"
                    type="number"
                    min={1}
                    value={spec.options?.concurrency ?? 4}
                    onChange={(e) =>
                      setSpec((s) => ({ ...s, options: { ...s.options, concurrency: Number(e.target.value) } }))
                    }
                  />
                </div>
                <div className="grid gap-1.5">
                  <Label htmlFor="job-part-size">Part size</Label>
                  <Input
                    id="job-part-size"
                    className="font-mono text-sm"
                    placeholder="16MiB"
                    value={spec.options?.part_size ?? ""}
                    onChange={(e) => setSpec((s) => ({ ...s, options: { ...s.options, part_size: e.target.value } }))}
                  />
                </div>
              </div>
              <div className="grid grid-cols-2 gap-4">
                <div className="grid gap-1.5">
                  <Label htmlFor="job-bwlimit">Bandwidth limit</Label>
                  <Input
                    id="job-bwlimit"
                    className="font-mono text-sm"
                    placeholder="100MiB/s"
                    value={spec.options?.bw_limit ?? ""}
                    onChange={(e) => setSpec((s) => ({ ...s, options: { ...s.options, bw_limit: e.target.value } }))}
                  />
                </div>
                <div className="grid gap-1.5">
                  <Label htmlFor="job-retries">Retries</Label>
                  <Input
                    id="job-retries"
                    className="font-mono text-sm"
                    type="number"
                    min={0}
                    value={spec.options?.retries ?? 5}
                    onChange={(e) =>
                      setSpec((s) => ({ ...s, options: { ...s.options, retries: Number(e.target.value) } }))
                    }
                  />
                </div>
              </div>
              <div className="grid gap-1.5">
                <Label htmlFor="job-compression">Compression</Label>
                <Select
                  value={spec.options?.compression ?? "none"}
                  onValueChange={(value) => setSpec((s) => ({ ...s, options: { ...s.options, compression: value ?? "none" } }))}
                >
                  <SelectTrigger id="job-compression" className="w-full">
                    <SelectValue placeholder="Compression" />
                  </SelectTrigger>
                  <SelectContent>
                    {COMPRESSION_OPTIONS.map((opt) => (
                      <SelectItem key={opt.value} value={opt.value}>
                        {opt.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              <div className="flex items-center gap-2">
                <Checkbox
                  id="job-dedup"
                  checked={false}
                  disabled
                  title="Not implemented: the API refuses dedup=true rather than silently ignoring it"
                />
                <Label htmlFor="job-dedup" className="font-normal text-muted-foreground">
                  Dedup — not implemented (the job would be rejected, not silently un-deduped)
                </Label>
              </div>
              <div className="flex items-center gap-2">
                <Checkbox
                  id="job-atomic"
                  checked={false}
                  disabled
                  title="Not implemented: per-item commits are atomic, whole-job rollback is not. The API refuses atomic=true."
                />
                <Label htmlFor="job-atomic" className="font-normal text-muted-foreground">
                  Atomic — not implemented (a failed run leaves a partial destination; nothing undoes it)
                </Label>
              </div>
            </TabsContent>

            <TabsContent value="verify" className="grid gap-4 py-3">
              <div className="grid gap-1.5">
                <Label htmlFor="job-verify">Verify mode</Label>
                <Select
                  value={spec.verify.mode}
                  onValueChange={(value) => setSpec((s) => ({ ...s, verify: { ...s.verify, mode: value as VerifyMode } }))}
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
              <div className="grid gap-1.5">
                <Label htmlFor="job-hash">Hash algorithm</Label>
                <Select
                  value={spec.verify.hash ?? "blake3"}
                  onValueChange={(value) => setSpec((s) => ({ ...s, verify: { ...s.verify, hash: value ?? "blake3" } }))}
                >
                  <SelectTrigger id="job-hash" className="w-full">
                    <SelectValue placeholder="Hash" />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="blake3">BLAKE3</SelectItem>
                    <SelectItem value="sha256">SHA-256</SelectItem>
                  </SelectContent>
                </Select>
              </div>
              <div className="flex items-center gap-2">
                <Checkbox
                  id="job-perms"
                  checked={spec.verify.perms ?? false}
                  onCheckedChange={(checked) =>
                    setSpec((s) => ({ ...s, verify: { ...s.verify, perms: checked === true } }))
                  }
                />
                <Label htmlFor="job-perms" className="font-normal">
                  Verify permissions/ownership too
                </Label>
              </div>
            </TabsContent>

            <TabsContent value="filters" className="grid gap-4 py-3" key={`filters-${resetKey}`}>
              <div className="grid gap-1.5">
                <Label>Include globs</Label>
                <SortableGlobList
                  values={spec.filters?.include ?? []}
                  onChange={(include) => setSpec((s) => ({ ...s, filters: { ...s.filters, include } }))}
                  placeholder="*.jpg"
                  addLabel="Add include pattern"
                  emptyHint="No include patterns — everything the source discovers is eligible."
                />
              </div>
              <div className="grid gap-1.5">
                <Label>Exclude globs</Label>
                <SortableGlobList
                  values={spec.filters?.exclude ?? []}
                  onChange={(exclude) => setSpec((s) => ({ ...s, filters: { ...s.filters, exclude } }))}
                  placeholder="*.tmp"
                  addLabel="Add exclude pattern"
                  emptyHint="No exclude patterns — nothing is filtered out."
                />
              </div>
              <div className="grid grid-cols-2 gap-4">
                <div className="grid gap-1.5">
                  <Label htmlFor="job-minsize">Min size</Label>
                  <Input
                    id="job-minsize"
                    className="font-mono text-sm"
                    placeholder="1KiB"
                    value={spec.filters?.min_size ?? ""}
                    onChange={(e) => setSpec((s) => ({ ...s, filters: { ...s.filters, min_size: e.target.value } }))}
                  />
                </div>
                <div className="grid gap-1.5">
                  <Label htmlFor="job-maxsize">Max size</Label>
                  <Input
                    id="job-maxsize"
                    className="font-mono text-sm"
                    placeholder="5TiB"
                    value={spec.filters?.max_size ?? ""}
                    onChange={(e) => setSpec((s) => ({ ...s, filters: { ...s.filters, max_size: e.target.value } }))}
                  />
                </div>
              </div>
            </TabsContent>

            <TabsContent value="schedule" className="grid gap-4 py-3">
              <div className="grid gap-1.5">
                <Label htmlFor="job-schedule-preset">Schedule</Label>
                <Select
                  value={schedulePreset}
                  onValueChange={(value) => {
                    const preset = SCHEDULE_PRESETS.find((p) => p.value === value);
                    if (preset && preset.value !== "custom") {
                      setSpec((s) => ({ ...s, schedule: preset.cron }));
                    }
                  }}
                >
                  <SelectTrigger id="job-schedule-preset" className="w-full">
                    <SelectValue placeholder="Schedule" />
                  </SelectTrigger>
                  <SelectContent>
                    {SCHEDULE_PRESETS.map((opt) => (
                      <SelectItem key={opt.value} value={opt.value}>
                        {opt.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
              {schedulePreset === "custom" && (
                <div className="grid gap-1.5">
                  <Label htmlFor="job-schedule-cron">Custom cron expression</Label>
                  <Input
                    id="job-schedule-cron"
                    className="font-mono text-sm"
                    placeholder="0 3 * * *"
                    value={spec.schedule ?? ""}
                    onChange={(e) => setSpec((s) => ({ ...s, schedule: e.target.value }))}
                  />
                </div>
              )}
            </TabsContent>
          </Tabs>

          <SheetFooter className="border-t">
            {/* A rejected spec (bad URI, unknown scheme, duplicate name) used
                to be reported only by a toast that vanished while the user was
                still looking at the form that caused it. */}
            {mutation.isError && (
              <InlineError
                title={isEditing ? "Could not save changes" : "Could not create this job"}
                error={mutation.error}
                detail="The form still holds everything you entered — adjust it and submit again."
              />
            )}
            <Button type="submit" disabled={!canSubmit}>
              {mutation.isPending ? (isEditing ? "Saving…" : "Creating…") : isEditing ? "Save changes" : "Create job"}
            </Button>
          </SheetFooter>
        </form>
      </SheetContent>
    </Sheet>
  );
}
