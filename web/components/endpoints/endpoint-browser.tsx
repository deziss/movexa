"use client";

import { useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import {
  DndContext,
  DragOverlay,
  closestCenter,
  pointerWithin,
  useDraggable,
  useDroppable,
  type CollisionDetection,
  type DragEndEvent,
  type DragStartEvent,
} from "@dnd-kit/core";
import { motion, useReducedMotion } from "motion/react";
import { Folder, FolderOpen, FolderTree, GripVertical, MousePointerClick, Boxes } from "lucide-react";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Skeleton } from "@/components/ui/skeleton";
import { Card, CardContent } from "@/components/ui/card";
import { Breadcrumb, BreadcrumbItem, BreadcrumbList, BreadcrumbSeparator } from "@/components/ui/breadcrumb";
import { EmptyState, InlineError } from "@/components/empty-state";
import { NewJobSheet } from "@/components/jobs/new-job-sheet";
import { browseEndpoint, listConnectors, type EndpointObject } from "@/lib/api";
import { formatBytes, formatDate } from "@/lib/format";
import { queryKeys } from "@/lib/query-keys";
import { containerVariants, itemVariants } from "@/lib/motion";
import { appendPathSegment, breadcrumbsFor } from "@/lib/uri";
import { cn } from "@/lib/utils";

function isDir(kind: string): boolean {
  return kind.toLowerCase().includes("dir");
}

/**
 * dnd-kit's default `rectIntersection` compares the *dragged node's* rect
 * against each droppable's. Here the dragged node is a full-width table row
 * (~1000px) and the droppables are breadcrumb labels a few characters wide,
 * so the required overlap almost never happened — the handlers all fired,
 * the drop target highlighted, and then releasing did nothing. Following the
 * pointer is both what the page's own copy promises ("drag a row onto a
 * breadcrumb") and the only thing that can actually hit a target that small;
 * `closestCenter` is the fallback so a release a few pixels off the label
 * still resolves to the crumb the user was aiming at rather than silently
 * dropping the gesture.
 */
const crumbCollisionDetection: CollisionDetection = (args) => {
  const within = pointerWithin(args);
  return within.length > 0 ? within : closestCenter(args);
};

/**
 * Pre-browse suggestions. `file://` is the one scheme that is guaranteed
 * browsable with no credentials at all, so it's the only one wired to browse
 * on click; the rest are templates whose host/bucket the user has to fill in
 * first, so clicking them loads the field instead of firing a request that
 * could only ever fail. Every scheme here is one the daemon actually
 * registers (see the live list rendered underneath).
 */
const START_URI = "file:///tmp";
const URI_TEMPLATES = [
  { uri: "s3://bucket/prefix", hint: "S3 / MinIO" },
  { uri: "sftp://host/var/backups", hint: "SFTP" },
  { uri: "gcs://bucket/prefix", hint: "Google Cloud Storage" },
];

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
          className="cursor-grab touch-none rounded text-muted-foreground hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring/50 active:cursor-grabbing"
          aria-label={`Drag "${obj.key}" onto a breadcrumb to start a job moving it there`}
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
        "-mx-1.5 rounded px-1.5 py-1 transition-colors",
        // Dashed outline on every crumb while a drag is in flight, so the
        // drop targets are discoverable instead of hidden until hovered.
        // (`outline-dashed` — Tailwind's `ring-*` has no style variant.)
        active && "outline-1 outline-dashed outline-primary/30",
        isOver && active && "bg-primary/20 outline-1 outline-primary/60",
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
  const inputRef = useRef<HTMLInputElement>(null);
  const reduceMotion = useReducedMotion();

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

  // The registered scheme list, same source of truth the dashboard's
  // "Supported Protocol Stack" panel uses — so the empty state tells the
  // user what this box actually accepts instead of guessing.
  const { data: connectors } = useQuery({
    queryKey: queryKeys.connectors,
    queryFn: listConnectors,
  });

  function navigate(next: string) {
    setUri(next);
    setUriInput(next);
  }

  function loadTemplate(next: string) {
    setUriInput(next);
    inputRef.current?.focus();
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
  const rows = objects ?? [];

  return (
    <DndContext
      collisionDetection={crumbCollisionDetection}
      onDragStart={handleDragStart}
      onDragEnd={handleDragEnd}
    >
      <motion.div
        className="grid gap-4"
        variants={containerVariants}
        initial={reduceMotion ? "show" : "hidden"}
        animate="show"
      >
        <motion.div variants={itemVariants}>
          <h1 className="font-heading flex items-center gap-2 text-2xl font-semibold tracking-tight">
            <FolderTree className="size-6 text-primary" /> Endpoints
          </h1>
          <p className="text-sm text-muted-foreground">
            Browse any connector URI. Drag a row onto a breadcrumb to start a job moving it there.
          </p>
        </motion.div>

        <motion.form variants={itemVariants} onSubmit={handleSubmit} className="flex flex-col gap-2 sm:flex-row sm:items-end">
          <div className="grid flex-1 gap-1.5">
            <Label htmlFor="endpoint-uri">URI</Label>
            <Input
              id="endpoint-uri"
              ref={inputRef}
              className="font-mono text-sm"
              placeholder="s3://bucket/prefix?endpoint=..."
              value={uriInput}
              onChange={(e) => setUriInput(e.target.value)}
            />
          </div>
          <Button type="submit" disabled={uriInput.trim().length === 0 || isFetching}>
            {isFetching ? "Browsing…" : "Browse"}
          </Button>
        </motion.form>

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
                          "font-mono text-xs hover:text-foreground",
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

        {/* Pre-browse: this page used to be a label, a field, a button, and
            then an acre of nothing. */}
        {!uri && (
          <motion.div variants={itemVariants}>
            <Card>
              <CardContent className="pt-2">
                <EmptyState
                  icon={FolderTree}
                  title="Nothing browsed yet"
                  description={
                    <>
                      Point Movexa at any storage system it has a connector for — a local path, an object store,
                      an SFTP host — and it lists what&apos;s there. Drill in by clicking folders, then drag a row
                      onto a breadcrumb above to open a pre-filled migration job moving it there.
                    </>
                  }
                  action={
                    <Button size="sm" onClick={() => navigate(START_URI)}>
                      <FolderOpen className="mr-1.5 size-3.5" /> Browse{" "}
                      <span className="ml-1 font-mono">{START_URI}</span>
                    </Button>
                  }
                />
                <div className="mx-auto max-w-lg space-y-3 pb-4 text-center">
                  <div>
                    <p className="text-xs text-muted-foreground">
                      …or start from a template and fill in your own host:
                    </p>
                    <div className="mt-2 flex flex-wrap items-center justify-center gap-2">
                      {URI_TEMPLATES.map((t) => (
                        <Button
                          key={t.uri}
                          variant="outline"
                          size="sm"
                          className="font-mono text-xs"
                          onClick={() => loadTemplate(t.uri)}
                          title={`${t.hint} — loads this template into the URI field`}
                        >
                          {t.uri}
                        </Button>
                      ))}
                    </div>
                  </div>
                  {connectors?.length ? (
                    <div className="rounded-md bg-accent/50 p-3 text-left text-xs text-muted-foreground">
                      <div className="flex items-center gap-1.5 font-semibold text-foreground">
                        <Boxes className="size-3.5 text-primary" /> Schemes this daemon accepts
                      </div>
                      <p className="mt-1 font-mono leading-relaxed">
                        {connectors
                          .map((c) => `${c.scheme}://`)
                          .sort()
                          .join("  ")}
                      </p>
                    </div>
                  ) : null}
                </div>
              </CardContent>
            </Card>
          </motion.div>
        )}

        {/* An unbrowsable URI is the single most likely thing to happen on
            this page (a typo, a missing credential, a host that's down), so
            it gets a real error panel and the table stays out of the way. */}
        {uri && isError && !isFetching && (
          <InlineError
            title="Could not browse that URI"
            error={error}
            detail={
              <>
                Tried <span className="font-mono">{uri}</span>. Check the scheme is registered, the path exists,
                and that any credentials it needs are configured as a saved remote.
              </>
            }
          />
        )}

        {uri && !(isError && !isFetching) && (
          <>
            {rows.length > 0 && (
              <p className="flex items-center gap-1.5 text-xs text-muted-foreground">
                <MousePointerClick className="size-3.5" />
                Click a folder to drill in, or drag a row&apos;s grip onto a breadcrumb to start a job moving it there.
              </p>
            )}
            <div className="min-w-0 rounded-md border">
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
                  ) : rows.length === 0 ? (
                    <TableRow className="hover:bg-transparent">
                      <TableCell colSpan={5}>
                        <EmptyState
                          icon={FolderOpen}
                          title="This location is empty"
                          description={
                            <>
                              <span className="font-mono">{uri}</span> resolved, but the connector reported no
                              objects under it. Try a parent breadcrumb, or a different prefix.
                            </>
                          }
                        />
                      </TableCell>
                    </TableRow>
                  ) : (
                    rows.map((obj) => {
                      const dragUri = appendPathSegment(uri, obj.key);
                      return (
                        <DraggableRow key={obj.key} obj={obj} dragUri={dragUri}>
                          <TableCell className="font-mono text-xs">
                            {isDir(obj.kind) ? (
                              <button
                                type="button"
                                onClick={() => navigate(dragUri)}
                                className="flex items-center gap-1.5 rounded hover:text-primary hover:underline focus-visible:ring-2 focus-visible:ring-ring/50"
                              >
                                <Folder className="size-3.5" /> {obj.key}
                              </button>
                            ) : (
                              obj.key
                            )}
                          </TableCell>
                          <TableCell>
                            <Badge variant="outline" className="font-mono text-xs">
                              {obj.kind}
                            </Badge>
                          </TableCell>
                          <TableCell className="text-right font-mono text-xs">
                            {isDir(obj.kind) ? "—" : formatBytes(obj.size)}
                          </TableCell>
                          <TableCell className="font-mono text-xs text-muted-foreground">
                            {formatDate(obj.mod_time)}
                          </TableCell>
                        </DraggableRow>
                      );
                    })
                  )}
                </TableBody>
              </Table>
            </div>
          </>
        )}
      </motion.div>

      <DragOverlay>
        {dragActiveKey ? (
          <div className="rounded-md border bg-popover px-2 py-1 font-mono text-xs shadow-lg">{dragActiveKey}</div>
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
