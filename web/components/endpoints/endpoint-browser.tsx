"use client";

import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import {
  DndContext,
  DragOverlay,
  useDraggable,
  useDroppable,
  type DragEndEvent,
  type DragStartEvent,
} from "@dnd-kit/core";
import { Folder, GripVertical } from "lucide-react";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Skeleton } from "@/components/ui/skeleton";
import { Breadcrumb, BreadcrumbItem, BreadcrumbList, BreadcrumbSeparator } from "@/components/ui/breadcrumb";
import { NewJobSheet } from "@/components/jobs/new-job-sheet";
import { browseEndpoint, type EndpointObject } from "@/lib/api";
import { formatBytes, formatDate } from "@/lib/format";
import { appendPathSegment, breadcrumbsFor } from "@/lib/uri";
import { cn } from "@/lib/utils";

function isDir(kind: string): boolean {
  return kind.toLowerCase().includes("dir");
}

function DraggableRow({ obj, dragUri, children }: { obj: EndpointObject; dragUri: string; children: React.ReactNode }) {
  const { attributes, listeners, setNodeRef, isDragging } = useDraggable({
    id: `row:${obj.key}`,
    data: { uri: dragUri, key: obj.key },
  });
  return (
    <TableRow ref={setNodeRef} data-dragging={isDragging || undefined} className="data-dragging:opacity-40">
      <TableCell className="w-4 pr-0">
        <button
          type="button"
          className="cursor-grab touch-none text-muted-foreground hover:text-foreground active:cursor-grabbing"
          aria-label="Drag to create a job with this as the source"
          {...attributes}
          {...listeners}
        >
          <GripVertical className="size-3.5" />
        </button>
      </TableCell>
      {children}
    </TableRow>
  );
}

function DroppableCrumb({ id, uri, active, children }: { id: string; uri: string; active: boolean; children: React.ReactNode }) {
  const { setNodeRef, isOver } = useDroppable({ id, data: { uri } });
  return (
    <span
      ref={setNodeRef}
      className={cn(
        "rounded px-1 -mx-1 transition-colors",
        isOver && active && "bg-primary/15 ring-1 ring-primary/40",
      )}
    >
      {children}
    </span>
  );
}

/**
 * Full file-browser experience: breadcrumb + click-to-drill-in navigation
 * (per-scheme-generic via lib/uri.ts's WHATWG URL-based path splicing), and
 * drag-a-row-onto-a-breadcrumb to pre-fill a New Job with that source →
 * destination pair (never a silent instant move — Movexa only ever moves
 * bytes through a planned+run Job).
 */
export function EndpointBrowser() {
  const [uriInput, setUriInput] = useState("");
  const [uri, setUri] = useState("");
  const [dragActiveKey, setDragActiveKey] = useState<string | null>(null);
  const [prefill, setPrefill] = useState<{ source: { uri: string }; dest: { uri: string } } | null>(null);
  const [prefillOpen, setPrefillOpen] = useState(false);

  const {
    data: objects,
    isFetching,
    isError,
    error,
  } = useQuery({
    queryKey: ["endpoints", "ls", uri],
    queryFn: () => browseEndpoint(uri),
    enabled: uri.length > 0,
  });

  function navigate(next: string) {
    setUri(next);
    setUriInput(next);
  }

  function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    navigate(uriInput.trim());
  }

  function handleDragStart(event: DragStartEvent) {
    setDragActiveKey(String(event.active.data.current?.key ?? ""));
  }

  function handleDragEnd(event: DragEndEvent) {
    setDragActiveKey(null);
    const { active, over } = event;
    if (!over) return;
    const sourceUri = active.data.current?.uri as string | undefined;
    const destUri = over.data.current?.uri as string | undefined;
    if (!sourceUri || !destUri || sourceUri === destUri) return;
    setPrefill({ source: { uri: sourceUri }, dest: { uri: destUri } });
    setPrefillOpen(true);
  }

  const crumbs = uri ? breadcrumbsFor(uri) : [];

  return (
    <DndContext onDragStart={handleDragStart} onDragEnd={handleDragEnd}>
      <div className="grid gap-4">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">Endpoints</h1>
          <p className="text-sm text-muted-foreground">
            Browse any connector URI. Drag a row onto a breadcrumb to start a job moving it there.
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

        {crumbs.length > 0 && (
          <Breadcrumb>
            <BreadcrumbList>
              {crumbs.map((c, i) => (
                <span key={c.uri} className="flex items-center gap-1.5">
                  {i > 0 && <BreadcrumbSeparator />}
                  <BreadcrumbItem>
                    <DroppableCrumb id={`crumb:${c.uri}`} uri={c.uri} active={dragActiveKey !== null}>
                      <button
                        type="button"
                        onClick={() => navigate(c.uri)}
                        className={cn(
                          "hover:text-foreground",
                          c.uri === uri && "font-medium text-foreground",
                        )}
                      >
                        {c.label}
                      </button>
                    </DroppableCrumb>
                  </BreadcrumbItem>
                </span>
              ))}
            </BreadcrumbList>
          </Breadcrumb>
        )}

        {uri && (
          <div className="rounded-md border">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead className="w-4" />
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
                      <TableCell colSpan={5}>
                        <Skeleton className="h-4 w-full" />
                      </TableCell>
                    </TableRow>
                  ))
                ) : isError ? (
                  <TableRow>
                    <TableCell colSpan={5} className="text-center text-destructive">
                      {error instanceof Error ? error.message : "Failed to browse endpoint."}
                    </TableCell>
                  </TableRow>
                ) : (objects ?? []).length === 0 ? (
                  <TableRow>
                    <TableCell colSpan={5} className="text-center text-muted-foreground">
                      No objects found at this URI.
                    </TableCell>
                  </TableRow>
                ) : (
                  (objects ?? []).map((obj) => {
                    const dragUri = appendPathSegment(uri, obj.key);
                    return (
                      <DraggableRow key={obj.key} obj={obj} dragUri={dragUri}>
                        <TableCell className="font-mono text-xs">
                          {isDir(obj.kind) ? (
                            <button
                              type="button"
                              onClick={() => navigate(dragUri)}
                              className="flex items-center gap-1.5 hover:text-primary hover:underline"
                            >
                              <Folder className="size-3.5" /> {obj.key}
                            </button>
                          ) : (
                            obj.key
                          )}
                        </TableCell>
                        <TableCell>
                          <Badge variant="outline">{obj.kind}</Badge>
                        </TableCell>
                        <TableCell className="text-right">{isDir(obj.kind) ? "—" : formatBytes(obj.size)}</TableCell>
                        <TableCell className="text-muted-foreground">{formatDate(obj.mod_time)}</TableCell>
                      </DraggableRow>
                    );
                  })
                )}
              </TableBody>
            </Table>
          </div>
        )}
      </div>

      <DragOverlay>
        {dragActiveKey ? (
          <div className="rounded-md border bg-popover px-2 py-1 text-xs font-mono shadow-lg">{dragActiveKey}</div>
        ) : null}
      </DragOverlay>

      {prefill && (
        <NewJobSheet
          prefill={prefill}
          open={prefillOpen}
          onOpenChange={setPrefillOpen}
          hideTrigger
        />
      )}
    </DndContext>
  );
}
