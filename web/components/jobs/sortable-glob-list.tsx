"use client";

import { useId, useState } from "react";
import {
  DndContext,
  type DragEndEvent,
  KeyboardSensor,
  PointerSensor,
  closestCenter,
  useSensor,
  useSensors,
} from "@dnd-kit/core";
import {
  SortableContext,
  arrayMove,
  sortableKeyboardCoordinates,
  useSortable,
  verticalListSortingStrategy,
} from "@dnd-kit/sortable";
import { CSS } from "@dnd-kit/utilities";
import { GripVertical, Plus, X } from "lucide-react";
import { Input } from "@/components/ui/input";
import { Button } from "@/components/ui/button";

/**
 * Drag-reorderable list of glob patterns — the one genuinely user-ordered,
 * user-editable list in JobSpec (filters.include / filters.exclude), so
 * it's where the "drag-reorder a list" requirement actually lands. Each row
 * needs a stable id for dnd-kit that isn't the glob text itself (two rows
 * can share the same in-progress text while editing).
 */
type Row = { id: string; value: string };

function SortableRow({
  row,
  onChange,
  onRemove,
  placeholder,
}: {
  row: Row;
  onChange: (value: string) => void;
  onRemove: () => void;
  placeholder: string;
}) {
  const { attributes, listeners, setNodeRef, transform, transition, isDragging } = useSortable({
    id: row.id,
  });

  return (
    <div
      ref={setNodeRef}
      style={{ transform: CSS.Transform.toString(transform), transition }}
      className="flex items-center gap-1.5"
      data-dragging={isDragging || undefined}
    >
      <button
        type="button"
        className="cursor-grab touch-none rounded text-muted-foreground hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring/50 active:cursor-grabbing"
        aria-label={row.value ? `Reorder pattern ${row.value}` : "Reorder pattern"}
        {...attributes}
        {...listeners}
      >
        <GripVertical className="size-4" />
      </button>
      <Input
        value={row.value}
        placeholder={placeholder}
        onChange={(e) => onChange(e.target.value)}
        aria-label="Glob pattern"
        // A glob is data, not prose — `*.{jpg,png}` is unreadable in a
        // proportional face.
        className="h-8 font-mono text-xs"
      />
      <Button type="button" variant="ghost" size="icon-sm" onClick={onRemove} aria-label="Remove pattern">
        <X className="size-3.5" />
      </Button>
    </div>
  );
}

export function SortableGlobList({
  values,
  onChange,
  placeholder,
  addLabel,
  emptyHint,
}: {
  values: string[];
  onChange: (values: string[]) => void;
  placeholder: string;
  addLabel: string;
  /** Says what an empty list *means* — a filter list with no rows isn't a
   * missing value, it's a real (and usually correct) configuration. */
  emptyHint?: string;
}) {
  const idPrefix = useId();
  // Rows carry a stable synthetic id (index-derived at mount) so dnd-kit can
  // track identity across reorders/edits independent of the glob text.
  const [rows, setRows] = useState<Row[]>(() =>
    values.map((value, i) => ({ id: `${idPrefix}-${i}`, value })),
  );
  const nextId = useState({ current: values.length })[0];

  const sensors = useSensors(
    useSensor(PointerSensor, { activationConstraint: { distance: 4 } }),
    useSensor(KeyboardSensor, { coordinateGetter: sortableKeyboardCoordinates }),
  );

  function commit(next: Row[]) {
    setRows(next);
    onChange(next.map((r) => r.value));
  }

  function handleDragEnd(event: DragEndEvent) {
    const { active, over } = event;
    if (!over || active.id === over.id) return;
    const oldIndex = rows.findIndex((r) => r.id === active.id);
    const newIndex = rows.findIndex((r) => r.id === over.id);
    commit(arrayMove(rows, oldIndex, newIndex));
  }

  return (
    <div className="grid gap-1.5">
      {rows.length === 0 && emptyHint ? (
        <p className="rounded-md border border-dashed px-2.5 py-2 text-xs text-muted-foreground">{emptyHint}</p>
      ) : null}
      <DndContext sensors={sensors} collisionDetection={closestCenter} onDragEnd={handleDragEnd}>
        <SortableContext items={rows.map((r) => r.id)} strategy={verticalListSortingStrategy}>
          <div className="grid gap-1.5">
            {rows.map((row) => (
              <SortableRow
                key={row.id}
                row={row}
                placeholder={placeholder}
                onChange={(value) => commit(rows.map((r) => (r.id === row.id ? { ...r, value } : r)))}
                onRemove={() => commit(rows.filter((r) => r.id !== row.id))}
              />
            ))}
          </div>
        </SortableContext>
      </DndContext>
      <Button
        type="button"
        variant="outline"
        size="sm"
        className="w-fit"
        onClick={() => {
          nextId.current += 1;
          commit([...rows, { id: `${idPrefix}-${nextId.current}`, value: "" }]);
        }}
      >
        <Plus className="size-3.5" />
        {addLabel}
      </Button>
    </div>
  );
}
