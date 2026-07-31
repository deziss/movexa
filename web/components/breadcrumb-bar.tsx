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

type Crumb = { label: string; href?: string };

function crumbsFor(pathname: string, runId?: string): Crumb[] {
  if (pathname === "/") return [{ label: "Jobs" }];
  if (pathname === "/runs") return [{ label: "Runs" }];
  if (pathname.startsWith("/runs/")) {
    return [
      { label: "Runs", href: "/runs" },
      { label: runId ? `${runId.slice(0, 8)}…` : "Run" },
    ];
  }
  if (pathname.startsWith("/endpoints")) return [{ label: "Endpoints" }];
  return [{ label: pathname }];
}

export function BreadcrumbBar() {
  const pathname = usePathname();
  const params = useParams<{ id?: string }>();
  const crumbs = crumbsFor(pathname, params?.id);

  return (
    <div className="flex h-12 shrink-0 items-center gap-2 border-b px-4">
      <SidebarTrigger className="-ml-1" />
      <Separator orientation="vertical" className="mr-1 h-4" />
      <Breadcrumb>
        <BreadcrumbList>
          {crumbs.map((c, i) => (
            <span key={i} className="flex items-center gap-1.5">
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
