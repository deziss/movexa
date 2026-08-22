"use client";

import { useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { motion, useReducedMotion } from "motion/react";
import { Check, Network, RefreshCw, Search, SearchX, Server, Trash2, X } from "lucide-react";
import { deleteConnectorConfig, listConnectorConfigs, listConnectors } from "@/lib/api";
import { queryKeys } from "@/lib/query-keys";
import { containerVariants, itemVariants } from "@/lib/motion";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Badge } from "@/components/ui/badge";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Skeleton } from "@/components/ui/skeleton";
import { EmptyState, InlineError } from "@/components/empty-state";
import { SavedRemotesSheet } from "@/components/connectors/saved-remotes-sheet";
import { toast } from "sonner";

export function ConnectorsView() {
  const [search, setSearch] = useState("");
  const queryClient = useQueryClient();
  const reduceMotion = useReducedMotion();

  const { data: connectors, isLoading, error, refetch, isRefetching } = useQuery({
    queryKey: queryKeys.connectors,
    queryFn: () => listConnectors(),
  });

  const {
    data: savedConfigs,
    isLoading: isLoadingConfigs,
    isError: configsFailed,
    error: configsError,
  } = useQuery({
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
    <motion.div
      className="space-y-6"
      variants={containerVariants}
      initial={reduceMotion ? "show" : "hidden"}
      animate="show"
    >
      <motion.div variants={itemVariants} className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <h1 className="font-heading flex items-center gap-2 text-2xl font-semibold tracking-tight">
            <Network className="size-6 text-primary" /> Connectors &amp; Saved Remotes
          </h1>
          <p className="text-sm text-muted-foreground">
            Manage saved remote server/cloud connections &amp; registered protocol capabilities.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <SavedRemotesSheet />
          <Button variant="outline" size="sm" onClick={() => refetch()} disabled={isRefetching}>
            <RefreshCw className={`mr-2 size-4 ${isRefetching ? "animate-spin" : ""}`} /> Refresh
          </Button>
        </div>
      </motion.div>

      <motion.div variants={itemVariants}>
        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="text-base font-medium">Saved Remotes &amp; Credentials</CardTitle>
            <CardDescription>Configured server, cloud, and database profiles for job creation</CardDescription>
          </CardHeader>
          <CardContent>
            {isLoadingConfigs ? (
              <div className="space-y-2">
                <Skeleton className="h-10 w-full" />
                <Skeleton className="h-10 w-full" />
              </div>
            ) : configsFailed ? (
              <InlineError
                title="Could not load saved remotes"
                error={configsError}
                detail="Existing profiles are still stored — this page just couldn't read them."
              />
            ) : !savedConfigs || savedConfigs.length === 0 ? (
              <EmptyState
                icon={Server}
                title="No saved remotes configured yet"
                description="A saved remote is a reusable endpoint plus a secret reference — an S3 bucket, an SFTP host, a database — so you can pick it from a dropdown when creating a job instead of retyping a URI."
                action={<SavedRemotesSheet />}
              />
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
                            <Badge variant="outline" className="font-mono text-xs">{cfg.secret_ref}</Badge>
                          ) : (
                            <span className="text-muted-foreground">—</span>
                          )}
                        </TableCell>
                        <TableCell className="text-right">
                          <Button
                            variant="ghost"
                            size="icon-sm"
                            aria-label={`Delete saved remote "${cfg.name}"`}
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
      </motion.div>

      <motion.div variants={itemVariants}>
        <Card>
          <CardHeader className="pb-3">
            <div className="flex flex-col gap-4 sm:flex-row sm:items-center sm:justify-between">
              <div>
                <CardTitle className="text-base font-medium">Capability Matrix</CardTitle>
                <CardDescription>
                  {/* Counted from the registry the daemon reports, not a
                      hand-maintained "20+" — the same drift the dashboard's
                      protocol list already had to be fixed for. */}
                  {connectors?.length ? (
                    <>
                      <span className="font-mono">{connectors.length}</span> compiled-in protocol &amp; cloud connectors
                    </>
                  ) : (
                    "Compiled-in protocol & cloud connectors"
                  )}
                </CardDescription>
              </div>
              <div className="relative w-full sm:w-64">
                <Search className="absolute top-2.5 left-2.5 size-4 text-muted-foreground" />
                <Input
                  aria-label="Filter connectors by scheme"
                  placeholder="s3, postgres, sftp…"
                  className="pl-8 font-mono text-sm"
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
              <InlineError
                title="Failed to query connectors"
                error={error}
                detail="The daemon may be down, or /api/v1/connectors may be unreachable from this origin."
              />
            ) : !filteredConnectors || filteredConnectors.length === 0 ? (
              <EmptyState
                icon={SearchX}
                title={search ? "No connector matches that scheme" : "No connectors registered"}
                description={
                  search ? (
                    <>
                      Nothing in the registry starts with <span className="font-mono">{search}</span>. Clear the
                      filter to see the full matrix.
                    </>
                  ) : (
                    "The daemon reported an empty connector registry, which usually means internal/connreg wasn't linked into this build."
                  )
                }
                action={
                  search ? (
                    <Button variant="outline" size="sm" onClick={() => setSearch("")}>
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
                              <Check className="mx-auto size-4 text-emerald-500" aria-label="supported" />
                            ) : (
                              <X className="mx-auto size-4 text-muted-foreground/40" aria-label="not supported" />
                            )}
                          </TableCell>
                          <TableCell className="text-center">
                            {caps.random_write ? (
                              <Check className="mx-auto size-4 text-emerald-500" aria-label="supported" />
                            ) : (
                              <X className="mx-auto size-4 text-muted-foreground/40" aria-label="not supported" />
                            )}
                          </TableCell>
                          <TableCell className="text-center">
                            {caps.server_copy ? (
                              <Check className="mx-auto size-4 text-emerald-500" aria-label="supported" />
                            ) : (
                              <X className="mx-auto size-4 text-muted-foreground/40" aria-label="not supported" />
                            )}
                          </TableCell>
                          <TableCell className="text-center">
                            {caps.multipart ? (
                              <Check className="mx-auto size-4 text-emerald-500" aria-label="supported" />
                            ) : (
                              <X className="mx-auto size-4 text-muted-foreground/40" aria-label="not supported" />
                            )}
                          </TableCell>
                          <TableCell className="font-mono text-xs">
                            {caps.native_hash && caps.native_hash !== "none" ? (
                              <Badge variant="outline" className="font-mono text-xs">{caps.native_hash}</Badge>
                            ) : (
                              "—"
                            )}
                          </TableCell>
                          <TableCell>
                            <Badge variant="secondary" className="font-mono text-xs">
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
      </motion.div>
    </motion.div>
  );
}
