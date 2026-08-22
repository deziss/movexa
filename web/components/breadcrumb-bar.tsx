"use client";

import Link from "next/link";
import { usePathname, useParams } from "next/navigation";
import {
  Breadcrumb,
  BreadcrumbItem,
  BreadcrumbLink,
  BreadcrumbList,
  BreadcrumbPage,
  BreadcrumbSeparator,
} from "@/components/ui/breadcrumb";
import { Separator } from "@/components/ui/separator";
import { SidebarTrigger } from "@/components/ui/sidebar";

type Crumb = { label: string; href?: string; mono?: boolean };

// One entry per sidebar destination (app-sidebar.tsx's own NAV_ITEMS), plus
// the /runs/[id] case, which needs the live route param rather than a static
// label. Missing a route here used to fall through to rendering the raw
// pathname (e.g. literally "/dashboard") as the breadcrumb — every nav
// destination must be listed explicitly so that can't happen again.
const STATIC_LABELS: Record<string, string> = {
  "/dashboard": "Dashboard",
  "/": "Jobs",
  "/runs": "Runs",
  "/remotes": "Saved Remotes",
  "/endpoints": "Endpoints",
  "/connectors": "Connectors",
  "/advise": "AI Advisor",
  "/audit": "Audit Logs",
};

function crumbsFor(pathname: string, runId?: string): Crumb[] {
  if (pathname.startsWith("/runs/")) {
    return [
      { label: "Runs", href: "/runs" },
      { label: runId ? `${runId.slice(0, 8)}…` : "Run", mono: true },
    ];
  }
  return [{ label: STATIC_LABELS[pathname] ?? "Movexa" }];
}

export function BreadcrumbBar() {
  const pathname = usePathname();
  const params = useParams<{ id?: string }>();
  const crumbs = crumbsFor(pathname, params?.id);

  return (
    <div className="flex h-12 shrink-0 items-center gap-2 border-b bg-background/80 px-4 backdrop-blur-sm supports-backdrop-filter:bg-background/60">
      <SidebarTrigger className="-ml-1" />
      <Separator orientation="vertical" className="mr-1 h-4" />
      <Breadcrumb>
        <BreadcrumbList>
          {crumbs.map((c, i) => (
            <span key={i} className={`flex items-center gap-1.5 ${c.mono ? "font-mono text-xs" : ""}`}>
              {i > 0 && <BreadcrumbSeparator />}
              <BreadcrumbItem>
                {c.href ? (
                  <BreadcrumbLink render={<Link href={c.href} />}>{c.label}</BreadcrumbLink>
                ) : (
                  <BreadcrumbPage>{c.label}</BreadcrumbPage>
                )}
              </BreadcrumbItem>
            </span>
          ))}
        </BreadcrumbList>
      </Breadcrumb>
    </div>
  );
}
