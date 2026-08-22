"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import { Boxes, Cpu, FileClock, FolderTree, LayoutDashboard, ListChecks, Network, PlayCircle, Server, Sparkles } from "lucide-react";

import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupContent,
  SidebarGroupLabel,
  SidebarHeader,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
} from "@/components/ui/sidebar";
import { Separator } from "@/components/ui/separator";
import { Switch } from "@/components/ui/switch";
import { Label } from "@/components/ui/label";
import { ThemeToggle } from "@/components/theme-toggle";
import { useAdvancedMode } from "@/lib/advanced-mode";

const NAV_ITEMS = [
  { href: "/dashboard", label: "Dashboard", icon: LayoutDashboard, match: (p: string) => p === "/dashboard" },
  { href: "/", label: "Jobs", icon: ListChecks, match: (p: string) => p === "/" },
  { href: "/runs", label: "Runs", icon: PlayCircle, match: (p: string) => p.startsWith("/runs") },
  { href: "/remotes", label: "Saved Remotes", icon: Server, match: (p: string) => p.startsWith("/remotes") },
  { href: "/endpoints", label: "Endpoints", icon: FolderTree, match: (p: string) => p.startsWith("/endpoints") },
  { href: "/connectors", label: "Connectors", icon: Network, match: (p: string) => p.startsWith("/connectors") },
  { href: "/advise", label: "AI Advisor", icon: Sparkles, match: (p: string) => p.startsWith("/advise") },
  { href: "/audit", label: "Audit Logs", icon: FileClock, match: (p: string) => p.startsWith("/audit") },
];

export function AppSidebar() {
  const pathname = usePathname();
  const { advanced, setAdvanced } = useAdvancedMode();

  return (
    <Sidebar collapsible="icon">
      <SidebarHeader>
        <Link href="/dashboard" className="flex items-center gap-2 px-2 py-1.5 transition-opacity hover:opacity-80">
          <span className="relative flex shrink-0 items-center justify-center">
            <Boxes className="size-5 text-primary" />
            <span className="absolute -top-0.5 -right-0.5 size-1.5 rounded-full bg-signal shadow-[0_0_6px_var(--signal)]" />
          </span>
          <span className="font-heading text-sm font-semibold tracking-tight group-data-[collapsible=icon]:hidden">
            Movexa
          </span>
        </Link>
      </SidebarHeader>

      <SidebarContent>
        <SidebarGroup>
          <SidebarGroupLabel>Migrate</SidebarGroupLabel>
          <SidebarGroupContent>
            <SidebarMenu>
              {NAV_ITEMS.map((item) => (
                <SidebarMenuItem key={item.href}>
                  <SidebarMenuButton
                    isActive={item.match(pathname)}
                    tooltip={item.label}
                    render={<Link href={item.href} />}
                  >
                    <item.icon />
                    <span>{item.label}</span>
                  </SidebarMenuButton>
                </SidebarMenuItem>
              ))}
            </SidebarMenu>
          </SidebarGroupContent>
        </SidebarGroup>
      </SidebarContent>

      <SidebarFooter>
        <Separator className="mb-1" />
        <div className="flex items-center justify-between gap-2 px-2 py-1.5 group-data-[collapsible=icon]:hidden">
          <Label htmlFor="advanced-mode" className="text-xs text-muted-foreground">
            Advanced mode
          </Label>
          <Switch id="advanced-mode" checked={advanced} onCheckedChange={setAdvanced} />
        </div>
        <div className="flex items-center justify-center px-2 pb-1 group-data-[collapsible=icon]:hidden">
          <ThemeToggle />
        </div>
      </SidebarFooter>
    </Sidebar>
  );
}
