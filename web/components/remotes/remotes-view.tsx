"use client";

import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  Cloud,
  Database,
  HardDrive,
  KeyRound,
  Plus,
  RefreshCw,
  Search,
  Server,
  ShieldAlert,
  Trash2,
  Zap,
} from "lucide-react";
import { deleteConnectorConfig, listConnectorConfigs, type ConnectorConfig } from "@/lib/api";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Badge } from "@/components/ui/badge";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Skeleton } from "@/components/ui/skeleton";
import { SavedRemotesSheet } from "@/components/connectors/saved-remotes-sheet";
import { NewJobSheet } from "@/components/jobs/new-job-sheet";
import { toast } from "sonner";

function schemeBadgeVariant(scheme: string) {
  switch (scheme.toLowerCase()) {
    case "s3":
      return "default";
    case "sftp":
      return "secondary";
    case "azure":
    case "azureblob":
    case "gcs":
      return "outline";
    default:
      return "secondary";
  }
}

export function RemotesView() {
  const [search, setSearch] = useState("");
  const [newJobPrefill, setNewJobPrefill] = useState<{ source?: { uri: string; secret: string } }>({});
  const [jobSheetOpen, setJobSheetOpen] = useState(false);
  const queryClient = useQueryClient();

  const { data: savedConfigs, isLoading, error, refetch, isRefetching } = useQuery({
    queryKey: ["connector-configs"],
    queryFn: () => listConnectorConfigs(),
  });

  const deleteConfigMutation = useMutation({
    mutationFn: (name: string) => deleteConnectorConfig(name),
    onSuccess: (_, name) => {
      toast.success(`Deleted remote connection "${name}"`);
      queryClient.invalidateQueries({ queryKey: ["connector-configs"] });
    },
    onError: (err) => {
      toast.error(err instanceof Error ? err.message : "Failed to delete remote connection");
    },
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

  function handleUseInJob(cfg: ConnectorConfig) {
    const uri = constructUri(cfg);
    setNewJobPrefill({
      source: { uri, secret: cfg.secret_ref || "" },
    });
    setJobSheetOpen(true);
  }

  const filteredRemotes = savedConfigs?.filter(
    (c) =>
      c.name.toLowerCase().includes(search.toLowerCase()) ||
      c.scheme.toLowerCase().includes(search.toLowerCase()) ||
      (c.secret_ref && c.secret_ref.toLowerCase().includes(search.toLowerCase())),
  );

  const s3Count = savedConfigs?.filter((c) => c.scheme === "s3").length || 0;
  const sftpCount = savedConfigs?.filter((c) => c.scheme === "sftp").length || 0;
  const otherCount = (savedConfigs?.length || 0) - s3Count - sftpCount;

  return (
    <div className="space-y-6">
      {/* Header */}
      <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="flex items-center gap-2 text-2xl font-bold tracking-tight">
            <Server className="size-6 text-primary" /> Saved Remotes & Cloud Credentials
          </h1>
          <p className="text-sm text-muted-foreground">
            Manage reusable remote servers, S3 buckets, SFTP targets, and credentials for instant job creation.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <SavedRemotesSheet />
          <Button variant="outline" size="sm" onClick={() => refetch()} disabled={isRefetching}>
            <RefreshCw className={`mr-2 size-4 ${isRefetching ? "animate-spin" : ""}`} /> Refresh
          </Button>
        </div>
      </div>

      {/* Hidden NewJobSheet triggered when clicking "Use in New Job" */}
      <NewJobSheet
        open={jobSheetOpen}
        onOpenChange={setJobSheetOpen}
        prefill={newJobPrefill}
        hideTrigger
      />

      {/* Summary KPI Cards */}
      <div className="grid gap-4 sm:grid-cols-3">
        <Card>
          <CardHeader className="flex flex-row items-center justify-between pb-2">
            <CardTitle className="text-sm font-medium">Total Saved Remotes</CardTitle>
            <KeyRound className="size-4 text-muted-foreground" />
          </CardHeader>
          <CardContent>
            <div className="text-2xl font-bold">{savedConfigs?.length || 0}</div>
            <p className="text-xs text-muted-foreground">Configured remote targets</p>
          </CardContent>
        </Card>
        <Card>
          <CardHeader className="flex flex-row items-center justify-between pb-2">
            <CardTitle className="text-sm font-medium">Object Storage (S3/Cloud)</CardTitle>
            <Cloud className="size-4 text-muted-foreground" />
          </CardHeader>
          <CardContent>
            <div className="text-2xl font-bold">{s3Count}</div>
            <p className="text-xs text-muted-foreground">S3 / MinIO / GCS / Azure profiles</p>
          </CardContent>
        </Card>
        <Card>
          <CardHeader className="flex flex-row items-center justify-between pb-2">
            <CardTitle className="text-sm font-medium">SFTP / SSH Servers</CardTitle>
            <HardDrive className="size-4 text-muted-foreground" />
          </CardHeader>
          <CardContent>
            <div className="text-2xl font-bold">{sftpCount}</div>
            <p className="text-xs text-muted-foreground">Remote file server targets</p>
          </CardContent>
        </Card>
      </div>

      {/* Main Remotes Table */}
      <Card>
        <CardHeader className="pb-3">
          <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
            <div>
              <CardTitle className="text-base font-medium">Configured Remote Profiles</CardTitle>
              <CardDescription>Saved remote endpoints available for source and destination URI selection</CardDescription>
            </div>
            <div className="relative w-full sm:w-64">
              <Search className="absolute left-2.5 top-2.5 size-4 text-muted-foreground" />
              <Input
                placeholder="Search remote name, scheme, key..."
                className="pl-8 text-sm"
                value={search}
                onChange={(e) => setSearch(e.target.value)}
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
              <ShieldAlert className="size-4" /> Failed to load saved remotes: {(error as Error).message}
            </div>
          ) : !filteredRemotes || filteredRemotes.length === 0 ? (
            <div className="py-12 text-center">
              <Server className="mx-auto size-10 text-muted-foreground/40" />
              <h3 className="mt-3 text-sm font-semibold">No saved remotes found</h3>
              <p className="mt-1 text-xs text-muted-foreground">
                {search ? "No remote profiles match your filter." : "Save your first S3 bucket, SFTP server, or cloud storage remote."}
              </p>
              <div className="mt-4">
                <SavedRemotesSheet />
              </div>
            </div>
          ) : (
            <div className="rounded-md border">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Connection Name</TableHead>
                    <TableHead>Scheme / Protocol</TableHead>
                    <TableHead>Target Endpoint / Path</TableHead>
                    <TableHead>Secret / Key Reference</TableHead>
                    <TableHead className="text-right">Actions</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {filteredRemotes.map((cfg) => (
                    <TableRow key={cfg.name}>
                      <TableCell className="font-semibold">
                        <div className="flex items-center gap-2">
                          <Database className="size-4 text-primary" />
                          <span>{cfg.name}</span>
                        </div>
                      </TableCell>
                      <TableCell>
                        <Badge variant={schemeBadgeVariant(cfg.scheme)} className="font-mono text-xs">
                          {cfg.scheme}://
                        </Badge>
                      </TableCell>
                      <TableCell className="font-mono text-xs text-muted-foreground">
                        {cfg.config?.endpoint || cfg.config?.path || cfg.config?.host || "Default"}
                      </TableCell>
                      <TableCell className="font-mono text-xs">
                        {cfg.secret_ref ? (
                          <Badge variant="outline">{cfg.secret_ref}</Badge>
                        ) : (
                          <span className="text-muted-foreground">—</span>
                        )}
                      </TableCell>
                      <TableCell className="text-right">
                        <div className="flex items-center justify-end gap-2">
                          <Button
                            variant="outline"
                            size="sm"
                            onClick={() => handleUseInJob(cfg)}
                            className="text-xs"
                          >
                            <Zap className="mr-1 size-3 text-amber-500" /> Use in New Job
                          </Button>
                          <Button
                            variant="ghost"
                            size="icon-sm"
                            onClick={() => deleteConfigMutation.mutate(cfg.name)}
                            disabled={deleteConfigMutation.isPending}
                          >
                            <Trash2 className="size-4 text-destructive" />
                          </Button>
                        </div>
                      </TableCell>
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </div>
          )}
        </CardContent>
      </Card>
    </div>
  );
}
