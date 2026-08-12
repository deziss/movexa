"use client";

import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Check, Network, RefreshCw, Search, ShieldAlert, Trash2, X } from "lucide-react";
import { deleteConnectorConfig, listConnectorConfigs, listConnectors } from "@/lib/api";
import { queryKeys } from "@/lib/query-keys";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Badge } from "@/components/ui/badge";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Skeleton } from "@/components/ui/skeleton";
import { SavedRemotesSheet } from "@/components/connectors/saved-remotes-sheet";
import { toast } from "sonner";

export function ConnectorsView() {
  const [search, setSearch] = useState("");
  const queryClient = useQueryClient();

  const { data: connectors, isLoading, error, refetch, isRefetching } = useQuery({
    queryKey: queryKeys.connectors,
    queryFn: () => listConnectors(),
  });

  const { data: savedConfigs, isLoading: isLoadingConfigs } = useQuery({
    queryKey: ["connector-configs"],
    queryFn: () => listConnectorConfigs(),
  });

  const deleteConfigMutation = useMutation({
    mutationFn: (name: string) => deleteConnectorConfig(name),
    onSuccess: (_, name) => {
      toast.success(`Deleted connection "${name}"`);
      queryClient.invalidateQueries({ queryKey: ["connector-configs"] });
    },
    onError: (err) => {
      toast.error(err instanceof Error ? err.message : "Failed to delete connection");
    },
  });

  const filteredConnectors = connectors?.filter((c) =>
    c.scheme.toLowerCase().includes(search.toLowerCase())
  );

  return (
    <div className="space-y-6">
      <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="text-2xl font-bold tracking-tight flex items-center gap-2">
            <Network className="size-6 text-primary" /> Connectors & Saved Remotes
          </h1>
          <p className="text-sm text-muted-foreground">
            Manage saved remote server/cloud connections & registered protocol capabilities.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <SavedRemotesSheet />
          <Button variant="outline" size="sm" onClick={() => refetch()} disabled={isRefetching}>
            <RefreshCw className={`size-4 mr-2 ${isRefetching ? "animate-spin" : ""}`} /> Refresh
          </Button>
        </div>
      </div>

      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base font-medium">Saved Remotes & Credentials</CardTitle>
          <CardDescription>Configured server, cloud, and database profiles for job creation</CardDescription>
        </CardHeader>
        <CardContent>
          {isLoadingConfigs ? (
            <Skeleton className="h-12 w-full" />
          ) : !savedConfigs || savedConfigs.length === 0 ? (
            <div className="py-6 text-center text-sm text-muted-foreground">
              No saved remotes configured yet. Click &quot;Save Remote / Server&quot; above to create one.
            </div>
          ) : (
            <div className="rounded-md border">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead>Connection Name</TableHead>
                    <TableHead>Provider / Scheme</TableHead>
                    <TableHead>Endpoint / Path Config</TableHead>
                    <TableHead>Secret / Key Ref</TableHead>
                    <TableHead className="text-right">Actions</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {savedConfigs.map((cfg) => (
                    <TableRow key={cfg.name}>
                      <TableCell className="font-semibold">{cfg.name}</TableCell>
                      <TableCell>
                        <Badge variant="secondary" className="font-mono text-xs">{cfg.scheme}://</Badge>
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
                        <Button
                          variant="ghost"
                          size="icon-sm"
                          onClick={() => deleteConfigMutation.mutate(cfg.name)}
                          disabled={deleteConfigMutation.isPending}
                        >
                          <Trash2 className="size-4 text-destructive" />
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

      <Card>
        <CardHeader className="pb-3">
          <div className="flex items-center justify-between gap-4">
            <div>
              <CardTitle className="text-base font-medium">Capability Matrix</CardTitle>
              <CardDescription>20+ compiled-in protocol & cloud connectors</CardDescription>
            </div>
            <div className="relative w-64">
              <Search className="absolute left-2.5 top-2.5 size-4 text-muted-foreground" />
              <Input
                placeholder="Search scheme (e.g. s3, postgres)..."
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
              <ShieldAlert className="size-4" /> Failed to query connectors: {(error as Error).message}
            </div>
          ) : !filteredConnectors || filteredConnectors.length === 0 ? (
            <div className="py-12 text-center text-sm text-muted-foreground">
              No matching connectors found.
            </div>
          ) : (
            <div className="rounded-md border">
              <Table>
                <TableHeader>
                  <TableRow>
                    <TableHead className="w-[160px]">Scheme</TableHead>
                    <TableHead className="text-center">Random Read</TableHead>
                    <TableHead className="text-center">Random Write</TableHead>
                    <TableHead className="text-center">Server Copy</TableHead>
                    <TableHead className="text-center">Multipart</TableHead>
                    <TableHead>Native Hash</TableHead>
                    <TableHead>Locality</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {filteredConnectors.map((c) => {
                    const caps = c.capabilities || {};
                    return (
                      <TableRow key={c.scheme}>
                        <TableCell className="font-mono text-sm font-semibold text-primary">
                          {c.scheme}://
                        </TableCell>
                        <TableCell className="text-center">
                          {caps.random_read ? (
                            <Check className="size-4 text-emerald-500 mx-auto" />
                          ) : (
                            <X className="size-4 text-muted-foreground/40 mx-auto" />
                          )}
                        </TableCell>
                        <TableCell className="text-center">
                          {caps.random_write ? (
                            <Check className="size-4 text-emerald-500 mx-auto" />
                          ) : (
                            <X className="size-4 text-muted-foreground/40 mx-auto" />
                          )}
                        </TableCell>
                        <TableCell className="text-center">
                          {caps.server_copy ? (
                            <Check className="size-4 text-emerald-500 mx-auto" />
                          ) : (
                            <X className="size-4 text-muted-foreground/40 mx-auto" />
                          )}
                        </TableCell>
                        <TableCell className="text-center">
                          {caps.multipart ? (
                            <Check className="size-4 text-emerald-500 mx-auto" />
                          ) : (
                            <X className="size-4 text-muted-foreground/40 mx-auto" />
                          )}
                        </TableCell>
                        <TableCell className="font-mono text-xs">
                          {caps.native_hash && caps.native_hash !== "none" ? (
                            <Badge variant="outline">{caps.native_hash}</Badge>
                          ) : (
                            "-"
                          )}
                        </TableCell>
                        <TableCell>
                          <Badge variant="secondary" className="capitalize text-xs">
                            {caps.location || "lan"}
                          </Badge>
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
    </div>
  );
}
