import { cn } from "@/lib/utils";

/**
 * The one "nothing here yet" block, in dashboard-view's style: a large
 * low-opacity icon, a bold one-line statement of fact, a shorter line that
 * says what to do about it, and an optional call to action.
 *
 * Shared rather than re-typed per view for the same reason `runStatusBadge`
 * is: the app has ~10 distinct no-data conditions, and every one of them
 * that got hand-written came out as a different shade of "text-center
 * muted-foreground sentence."
 *
 * `icon` is typed structurally instead of as lucide's `LucideIcon` so it also
 * accepts a plain SVG component.
 */
export function EmptyState({
  icon: Icon,
  title,
  description,
  action,
  className,
}: {
  icon: React.ComponentType<{ className?: string; strokeWidth?: number; "aria-hidden"?: boolean }>;
  title: string;
  description?: React.ReactNode;
  action?: React.ReactNode;
  className?: string;
}) {
  return (
    <div className={cn("flex flex-col items-center justify-center px-6 py-12 text-center", className)}>
      <Icon className="size-10 text-muted-foreground/25" strokeWidth={1.5} aria-hidden />
      <p className="font-heading mt-3 text-sm font-semibold text-foreground">{title}</p>
      {description ? (
        <p className="mt-1 max-w-md text-xs leading-relaxed text-muted-foreground">{description}</p>
      ) : null}
      {action ? <div className="mt-4 flex flex-wrap items-center justify-center gap-2">{action}</div> : null}
    </div>
  );
}

/**
 * An API failure the user can still see after the toast has gone. TanStack
 * Query's `isError` gives us the condition; this gives it a shape that reads
 * as "this panel is broken" rather than a bare red sentence in a table cell.
 */
export function InlineError({
  title,
  error,
  detail,
  className,
}: {
  title: string;
  error?: unknown;
  detail?: React.ReactNode;
  className?: string;
}) {
  const message = error instanceof Error ? error.message : typeof error === "string" ? error : undefined;
  return (
    <div
      role="alert"
      className={cn(
        "flex flex-col gap-1 rounded-md border border-destructive/30 bg-destructive/10 p-3 text-sm text-destructive",
        className,
      )}
    >
      <span className="font-heading font-semibold">{title}</span>
      {message ? <span className="font-mono text-xs break-words opacity-90">{message}</span> : null}
      {detail ? <span className="text-xs opacity-80">{detail}</span> : null}
    </div>
  );
}
