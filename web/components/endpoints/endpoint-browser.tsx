"use client";

import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Skeleton } from "@/components/ui/skeleton";
import { browseEndpoint } from "@/lib/api";
import { formatBytes, formatDate } from "@/lib/format";

/**
 * Phase 1 scope: a flat object listing for a single URI, re-browsed on
 * demand. No breadcrumb/tree navigation — per the brief, a "current URI"
 * input the user edits and resubmits is an acceptable simple UX here, and
 * building a safe "click a dir row to drill in" affordance would need to
 * correctly splice path segments across arbitrary schemes (file://, s3://,
 * sftp://) and preserve query strings (s3 endpoint params etc.) — that's
 * more surface area than this stub's browser needs.
 */
export function EndpointBrowser() {
  const [uriInput, setUriInput] = useState("");
  const [submittedUri, setSubmittedUri] = useState("");

  const {
    data: objects,
    isFetching,
    isError,
    error,
  } = useQuery({
    queryKey: ["endpoints", "ls", submittedUri],
    queryFn: () => browseEndpoint(submittedUri),
    enabled: submittedUri.length > 0,
  });

  function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    setSubmittedUri(uriInput.trim());
  }

  return (
    <div className="grid gap-4">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Endpoints</h1>
        <p className="text-sm text-muted-foreground">
          Browse objects at a connector URI via <code>GET /endpoints/ls</code>.
        </p>
      </div>

      <form onSubmit={handleSubmit} className="flex items-end gap-2">
        <div className="grid flex-1 gap-1.5">
          <Label htmlFor="endpoint-uri">URI</Label>
          <Input
            id="endpoint-uri"
            placeholder="s3://bucket/prefix?endpoint=..."
            value={uriInput}
            onChange={(e) => setUriInput(e.target.value)}
          />
        </div>
        <Button type="submit" disabled={uriInput.trim().length === 0 || isFetching}>
          {isFetching ? "Browsing…" : "Browse"}
        </Button>
      </form>

      {submittedUri && (
        <div className="rounded-md border">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Key</TableHead>
                <TableHead>Kind</TableHead>
                <TableHead className="text-right">Size</TableHead>
                <TableHead>Modified</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {isFetching ? (
                Array.from({ length: 3 }).map((_, i) => (
                  <TableRow key={i}>
                    <TableCell colSpan={4}>
                      <Skeleton className="h-4 w-full" />
                    </TableCell>
                  </TableRow>
                ))
              ) : isError ? (
                <TableRow>
                  <TableCell colSpan={4} className="text-center text-destructive">
                    {error instanceof Error ? error.message : "Failed to browse endpoint."}
                  </TableCell>
                </TableRow>
              ) : (objects ?? []).length === 0 ? (
                <TableRow>
                  <TableCell colSpan={4} className="text-center text-muted-foreground">
                    No objects found at this URI.
                  </TableCell>
                </TableRow>
              ) : (
                (objects ?? []).map((obj) => (
                  <TableRow key={obj.key}>
                    <TableCell className="font-mono text-xs">{obj.key}</TableCell>
                    <TableCell>
                      <Badge variant="outline">{obj.kind}</Badge>
                    </TableCell>
                    <TableCell className="text-right">
                      {obj.kind.toLowerCase().includes("dir") ? "—" : formatBytes(obj.size)}
                    </TableCell>
                    <TableCell className="text-muted-foreground">{formatDate(obj.mod_time)}</TableCell>
                  </TableRow>
                ))
              )}
            </TableBody>
          </Table>
        </div>
      )}
    </div>
  );
}
